//! Two independent TLS endpoints on a lossless memory link. The test owns
//! all drivers through one JoinSet, including both binding lifetimes.
use std::{
    future::Future,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use kasen_handshake::{client::ServerTarget, clock::SystemClock};
use nitori_clock_tokio::TokioClock;
use nitori_crypto::Random as _;
use nitori_crypto_aws_lc::AwsLcBackend;
use sakuya_connection::{
    connection_driver::Connection,
    prelude::*,
    v1::{
        self,
        aead_usage::KeyUpdateThreshold,
        application_handles::{
            connection::ConnectionHandle, established_layer::EstablishedLayerHandle,
        },
        retry::ContinueOnRetry,
    },
};
use sakuya_connection_datagram::{self as datagram, DatagramConnectionArgs};
use sakuya_connection_reset_stream_at::{self as reset_stream_at, ResetStreamAtConnectionArgs};
use sakuya_datagram_routing_v1::route::recognizer::{ConnectionIdGenerator, ConnectionIdLengths};
use sakuya_endpoint_v1::{
    address_token::{
        AddressTokenKey, AddressTokenLifetimes, AeadAddressTokens, AeadNewTokenIssuer,
    },
    choices::EndpointChoices,
    client_token::BoundedAddressTokenStore,
    config::{
        BindingDeclarations, ClientConfig, ClientCryptoReceiveCapacities, EndpointConfig,
        ServerConnectionConfig, ServerCryptoReceiveCapacities,
    },
    endpoint::Endpoint,
    issuer::generator::{ConnectionIdLimits, DeduplicatingConnectionIdGenerator},
    part::PassThroughPart,
    quota::ServerQuotas,
    retry::{CapacityFraction, LoadStatelessRetryPolicy},
    role::{AcceptingServer, ClientConnectionChoices, ConnectingClient, ServerConnectionChoices},
    unmatched::{
        RoutingConfig,
        admission::{Admission, ServerLoad},
        queue::queued,
        serving::{InitialService, initial_server},
    },
};
use sakuya_recovery_v1::loss::LossThresholds;
use sakuya_sync_std::endpoint::LockingEndpointSynchronization;
use sakuya_test_support::{
    driving::{self, SharedStart},
    network::{DirectionImpairments, Impairments, MemoryLink, MemoryNetwork},
    tls::{self, KasenClientConfiguration, KasenServerConfiguration},
};
use sakuya_var_int::VarInt;
use sakuya_wire::parts::{List, Sum, list};
use sakuya_wire_v1::{
    connection_id::{ConnectionIdLength, NonEmptyCid, StatelessResetToken},
    stream_count::StreamCount,
    transport_parameters::{
        TransportParameters,
        integer::{
            ActiveConnectionIdLimit, InitialMaxData, InitialMaxStreamDataBidiLocal,
            InitialMaxStreamDataBidiRemote, InitialMaxStreamDataUni, InitialMaxStreamsBidi,
            InitialMaxStreamsUni, MaxIdleTimeout,
        },
    },
};
use tokio::task::{JoinSet, LocalSet};

/// The endpoints of the tests.
pub struct Host;

impl EndpointChoices for Host {
    type Links = Sum![MemoryLink<TokioClock>];
    type Clock = TokioClock;
    type Crypto = AwsLcBackend;
    type Random = AwsLcBackend;
    type WallClock = SystemClock;
    type ConnectionIds = DeduplicatingConnectionIdGenerator<RandomConnectionIds>;
    type Recognizer = ConnectionIdLengths;
    /// Locks of `std`: the layers go to other threads.
    type Synchronization = LockingEndpointSynchronization;
}

/// The stateless reset token of `id`: a test that saw the connection ID on the
/// network can make a stateless reset.
pub fn stateless_reset_token(id: [u8; 8]) -> StatelessResetToken {
    let mut token = [0; 16];
    token[..8].copy_from_slice(&id);
    token[8..].copy_from_slice(&id);
    StatelessResetToken::new(token)
}

/// Connection IDs of eight random bytes.
#[derive(Clone)]
pub struct RandomConnectionIds;

impl ConnectionIdGenerator for RandomConnectionIds {
    type Config = Self;

    fn new(_: &Self) -> Self {
        Self
    }

    fn generate(&mut self) -> (NonEmptyCid, StatelessResetToken) {
        let id: [u8; 8] = AwsLcBackend.random().unwrap();
        (
            NonEmptyCid::try_from(&id[..]).unwrap(),
            stateless_reset_token(id),
        )
    }

    fn stateless_reset_token(_: &Self, _: &NonEmptyCid) -> Option<StatelessResetToken> {
        None
    }
}
use kasen_handshake::extension::alpn::{ProtocolName, ProtocolNameList};

/// Application errors and stream storage shared by the two QUIC endpoints.
pub struct Choices;
sakuya_connection_defaults::host_choices!(impl for Choices {
 common {
 type ApplicationError = crate::ApplicationCloseError;
 type Streams = v1::streams::owned::OwnedStreamSetFamily;
 }
});
fn thresholds() -> LossThresholds {
    LossThresholds::recommended(Duration::from_millis(1)).unwrap()
}

fn endpoint_config() -> EndpointConfig<Host> {
    EndpointConfig {
        clock: TokioClock,
        crypto: AwsLcBackend,
        random: AwsLcBackend,
        wall_clock: SystemClock,
        connection_ids: DeduplicatingConnectionIdGenerator::new(
            RandomConnectionIds,
            ConnectionIdLimits {
                total: 1024.try_into().unwrap(),
                attempts: 3.try_into().unwrap(),
            },
        ),
        recognizer: ConnectionIdLengths::new([ConnectionIdLength::new(8).unwrap()]),
    }
}

/// What one side of a connection lets its peer send, and when it updates its
/// keys.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Whether this side accepts RESET_STREAM_AT.
    pub reset_stream_at: bool,
    /// The bytes on all streams together before the first MAX_DATA.
    pub data: u32,
    /// The bytes on each stream before its first MAX_STREAM_DATA.
    pub stream_data: u32,
    /// The bidirectional streams open at once.
    pub bidirectional: u32,
    /// The unidirectional streams open at once.
    pub unidirectional: u32,
    /// The connection IDs of the peer that the side keeps.
    pub connection_ids: u32,
    /// After how many packets with one generation of 1-RTT keys the side
    /// updates them; `None` leaves it to the limit of the cipher.
    pub key_update_after: Option<NonZeroU64>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            reset_stream_at: true,
            data: 1 << 20,
            stream_data: 1 << 18,
            bidirectional: 8,
            unidirectional: 16,
            connection_ids: 2,
            key_update_after: None,
        }
    }
}

/// Listening address on the in-memory network.
pub const SERVER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 443);
/// Client binding on the in-memory network.
pub const CLIENT: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 50_000);

/// A network in memory whose datagrams take 10 ms each way.
pub fn memory_network() -> MemoryNetwork<TokioClock> {
    MemoryNetwork::new(
        TokioClock,
        1,
        SERVER,
        Impairments::both(DirectionImpairments {
            delay: Duration::from_millis(10),
            ..Default::default()
        }),
    )
}
sakuya_test_support::handshake_types!(Choices, server KasenServerConfiguration, client KasenClientConfiguration);

type ServerChoices = ServerConnectionChoices<Host, Choices, AeadNewTokenIssuer<AwsLcBackend>>;
type ClientChoices = ClientConnectionChoices<Host, Choices, ClientTokens, ContinueOnRetry>;
type Parts = List![v1::Part, datagram::Part, reset_stream_at::Part];
type EndpointParts = List![
    v1::Part,
    PassThroughPart<datagram::Part>,
    PassThroughPart<reset_stream_at::Part>
];

/// Server-side QUIC stack with datagrams and reliable resets.
pub struct ServerComposition;
/// Client-side QUIC stack with datagrams and reliable resets.
pub struct ClientComposition;
sakuya_connection::composition!(impl Send for ServerComposition: server ServerChoices, [v1::Part, datagram::Part, reset_stream_at::Part]);
sakuya_connection::composition!(impl Send for ClientComposition: client ClientChoices, [v1::Part, datagram::Part, reset_stream_at::Part]);

type ServerTokens = AeadAddressTokens<AwsLcBackend>;
type ClientTokens = BoundedAddressTokenStore<ServerTarget, LockingEndpointSynchronization>;
type Server = AcceptingServer<ServerComposition, EndpointParts, ServerTokens>;
type Client = ConnectingClient<ClientComposition, EndpointParts, ClientTokens, ContinueOnRetry>;

/// The configurations of the three parts, for the connections of `$choices`,
/// with independently configured datagram and reliable reset advertisements.
macro_rules! part_configs {
    ($choices:ty, $limits:expr, $datagram_frames:expr) => {{
        let limits: Limits = $limits;
        let mut parameters = TransportParameters::<Vec<u8>>::new();
        parameters.set(MaxIdleTimeout::new(VarInt::from_u32(30_000)));
        parameters.set(InitialMaxData::new(VarInt::from_u32(limits.data)));
        let stream = VarInt::from_u32(limits.stream_data);
        parameters.set(InitialMaxStreamDataBidiLocal::new(stream));
        parameters.set(InitialMaxStreamDataBidiRemote::new(stream));
        parameters.set(InitialMaxStreamDataUni::new(stream));
        let connection_ids = VarInt::from_u32(limits.connection_ids);
        parameters.set(ActiveConnectionIdLimit::new(connection_ids).unwrap());
        let streams = |count: u32| StreamCount::new(count.into()).unwrap();
        parameters.set(InitialMaxStreamsBidi::new(streams(limits.bidirectional)));
        parameters.set(InitialMaxStreamsUni::new(streams(limits.unidirectional)));
        list![
            sakuya_endpoint_v1::v1::ConnectionConfig::<$choices, Parts> {
                transport_parameters: parameters.known,
                key_update: KeyUpdateThreshold {
                    after_packets: limits.key_update_after,
                },
                ..Default::default()
            },
            DatagramConnectionArgs {
                transport_parameters: list![
                    $datagram_frames.map(sakuya_wire_datagram::MaxDatagramFrameSize::new)
                ],
                queues: Default::default(),
                resumed_parameters_policy: v1::parameters::UseConfiguredParameters,
            },
            ResetStreamAtConnectionArgs {
                transport_parameters: list![
                    limits
                        .reset_stream_at
                        .then_some(sakuya_wire_reset_stream_at::ResetStreamAt)
                ],
                resumed_parameters_policy: v1::parameters::UseConfiguredParameters,
            }
        ]
    }};
}

type Shared<C> = Arc<Mutex<Connection<C>>>;

/// The handle of the established layer of a connection.
pub type Established<C> = EstablishedLayerHandle<Shared<C>>;

/// Keeps both endpoints and their drivers alive for an established connection.
pub struct Pair {
    /// Client side of the connection.
    pub client: Established<ClientComposition>,
    /// Server side of the connection.
    pub server: Established<ServerComposition>,
    _tasks: JoinSet<()>,
    _endpoints: [Endpoint<Host>; 2],
}

/// Runs the test and its local tasks with a 20-second timeout.
pub fn run(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, async {
        tokio::time::timeout(Duration::from_secs(20), test)
            .await
            .expect("TLS/QUIC or application stalled")
    });
}

/// Connects with default limits and the given server datagram frame size.
pub async fn connect(protocol: &'static [u8], peer: Option<VarInt>) -> Pair {
    with_limits(protocol, peer, Limits::default()).await
}

/// Negotiates the given application protocol with custom server limits.
pub async fn with_limits(protocol: &'static [u8], peer: Option<VarInt>, limits: Limits) -> Pair {
    handshake(Some(protocol), peer, limits).await
}

/// Establishes a QUIC connection with optional ALPN and server datagram support.
pub async fn handshake(
    protocol: Option<&'static [u8]>,
    peer: Option<VarInt>,
    limits: Limits,
) -> Pair {
    let mut tasks = JoinSet::new();
    let clock = tls::tls_clock();
    let alpn = protocol.map(|name| ProtocolName::new(Bytes::from_static(name)).unwrap());
    let network = memory_network();
    let quotas = ServerQuotas::default();
    let queues = queued::<Host>(quotas.version_negotiation_queue_capacity);
    let server_endpoint =
        Endpoint::new(endpoint_config(), RoutingConfig::default(), queues.receiver).unwrap();
    let tokens = ServerTokens::new(
        AwsLcBackend,
        AddressTokenKey::generate(&AwsLcBackend).unwrap(),
        AddressTokenLifetimes::default(),
        Default::default(),
    )
    .unwrap();
    let InitialService {
        server: mut initials,
        replies,
    } = initial_server(
        queues.initials,
        Admission::new(tokens, quotas.used_new_tokens_capacity),
        LoadStatelessRetryPolicy::new(CapacityFraction::new(1, 2.try_into().unwrap()).unwrap()),
        quotas.retry_send_set_capacity,
    );
    tasks.spawn_local(async move {
        replies.run().await;
    });
    let (_, serving) = server_endpoint
        .add_accepting_binding(network.bind(SERVER), BindingDeclarations::default())
        .unwrap();
    tasks.spawn_local(async move {
        let _ = serving.await;
    });
    let unmatched = queued::<Host>(quotas.version_negotiation_queue_capacity).receiver;
    let client_endpoint =
        Endpoint::new(endpoint_config(), RoutingConfig::default(), unmatched).unwrap();
    let (binding, connecting) = client_endpoint
        .add_connect_only_binding(network.bind(CLIENT), BindingDeclarations::default())
        .unwrap();
    tasks.spawn_local(async move {
        let _ = connecting.await;
    });
    let outgoing = binding.connect_link(SERVER).await.unwrap();
    let target = ServerTarget::from_host_name("example.com").unwrap();
    let config = ClientConfig::new(
        ClientCryptoReceiveCapacities {
            initial: 16 * 1024 + 4,
            handshake: 64 * 1024 + 4,
            one_rtt: 16 * 1024 + 4,
        },
        thresholds(),
        part_configs!(
            ClientChoices,
            Limits::default(),
            Some(VarInt::from(datagram::RECOMMENDED_MAX_DATAGRAM_FRAME_SIZE))
        ),
        ClientTokens::new(),
        ContinueOnRetry,
    )
    .unwrap();
    let mut client_tls = tls::client_configuration(&clock, 1);
    client_tls.application_protocols = alpn
        .clone()
        .map(|p| ProtocolNameList::new(vec![p]).unwrap());
    let SharedStart { connection, driver } = driving::share(
        outgoing
            .configure::<Client>(config, target)
            .start()
            .unwrap(),
        client_tls,
        |c| Arc::new(Mutex::new(c)),
    );
    tasks.spawn_local(async move { drop(driver.await) });
    let client = ConnectionHandle::new(connection).unwrap();

    let load = || ServerLoad {
        waiting: 0,
        capacity: quotas.incoming_queue_capacity,
    };
    let attempt = initials.next(load).await.unwrap().unwrap();
    let input = attempt.initial_arrived().await.unwrap();
    let config = ServerConnectionConfig::<ServerChoices, EndpointParts>::new(
        ServerCryptoReceiveCapacities {
            initial: 16 * 1024 + 4,
            handshake: 4096,
        },
        thresholds(),
        part_configs!(ServerChoices, limits, peer),
    )
    .unwrap();
    let mut server_tls = tls::server_configuration(&clock);
    server_tls
        .targets
        .insert("example.com", "web", alpn.into_iter().collect());
    let SharedStart { connection, driver } =
        driving::share(input.start::<Server>(config).unwrap(), server_tls, |c| {
            Arc::new(Mutex::new(c))
        });
    tasks.spawn_local(async move { drop(driver.await) });
    let server = ConnectionHandle::new(connection).unwrap();
    let (client, server) = tokio::join!(client.established(), server.established());
    Pair {
        client: client.unwrap(),
        server: server.unwrap(),
        _tasks: tasks,
        _endpoints: [client_endpoint, server_endpoint],
    }
}

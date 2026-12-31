use super::*;

/// The REDIRECT detail value (§9.4.2.1). An empty URI reuses this session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Redirect<B = Bytes> {
    /// Connect URI bytes.
    pub connect_uri: B,
    /// Target namespace.
    pub namespace: Vec<B>,
    /// Empty for namespace-scoped requests only.
    pub name: B,
}
impl<B: Buf + SplitTo> Redirect<B> {
    /// Decode an exact detail value. The enclosing KVP already bounds the URI.
    pub fn decode(mut raw: B) -> Result<Self> {
        let connect_uri = binary(&mut raw, u16::MAX.into())?;
        let namespace = namespace(&mut raw)?;
        let name = name_field(&mut raw, &namespace)?;
        end(&raw)?;
        Ok(Self {
            connect_uri,
            namespace,
            name,
        })
    }
}
impl<B: Buf> Redirect<B> {
    /// Apply the receiver role and the original request's scope, which are
    /// unavailable from REQUEST_ERROR alone.
    pub fn validate(&self, request: MessageType, server: bool) -> Result<()> {
        if server && self.connect_uri.has_remaining() {
            return Err(WireError::RedirectRole);
        }
        match request {
            MessageType::SubscribeNamespace
            | MessageType::PublishNamespace
            | MessageType::SubscribeTracks => {
                if self.name.has_remaining() {
                    return Err(WireError::UnexpectedTrackName);
                }
            }
            MessageType::Fetch
            | MessageType::Publish
            | MessageType::Subscribe
            | MessageType::TrackStatus => {
                if !self.name.has_remaining() {
                    return Err(WireError::EmptyTrackName);
                }
            }
            _ => return Err(WireError::UnexpectedMessage { id: request as u64 }),
        }
        Ok(())
    }
}
impl<B: Buf + SplitTo + Clone> Message<B> {
    /// Resolve only applicable details. Validate the target against the
    /// originating request with [`Redirect::validate`] before following it.
    pub fn redirect(&self) -> Result<Option<Redirect<B>>> {
        let Self::RequestError {
            code: RequestCode::REDIRECT,
            details,
            ..
        } = self
        else {
            return Ok(None);
        };
        let mut redirects = details.iter().filter_map(|detail| match detail {
            KeyValue::Bytes(v) if u64::from(v.key()) == 1 => Some(v.value()),
            _ => None,
        });
        let raw = redirects.next().ok_or(WireError::MissingRedirect)?;
        if redirects.next().is_some() {
            return Err(WireError::Sequence {
                source: SequenceError::Duplicate { key: 1 },
            });
        }
        Redirect::decode(raw.clone()).map(Some)
    }
}

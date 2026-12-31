use super::*;

/// Failures reserving an in-flight operation, before any transport I/O.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub(super) enum LoanError {
    #[snafu(display("session admission failed"))]
    Admission { source: AdmissionError },
    #[snafu(display("request no longer owns a publication"))]
    RequestEnded { source: RequestEndedError },
    #[snafu(display("cannot reserve another in-flight operation"))]
    Exhausted { source: ExhaustedError },
}
impl LoanError {
    pub(super) fn opening<F>(self) -> OpenSubgroupError<F> {
        match self {
            Self::Admission { source } => OpenSubgroupError::Admission { source },
            Self::RequestEnded { source } => OpenSubgroupError::RequestEnded { source },
            Self::Exhausted { source } => OpenSubgroupError::Exhausted { source },
        }
    }
    pub(super) fn writing<F>(self) -> WriteError<F> {
        match self {
            Self::Admission { source } => WriteError::Admission { source },
            Self::RequestEnded { source } => WriteError::RequestEnded { source },
            Self::Exhausted { source } => WriteError::Exhausted { source },
        }
    }
}

// Declared before taking an endpoint. Returning a poll or unwinding drops
// any detached endpoint before allowing a concurrent DONE to pass.
pub(super) struct Loan<'a, T: Transport, C: Clock, Z: Synchronization> {
    h: &'a SessionHandle<T, C, Z>,
    owner: RequestId,
}
impl<'a, T: Transport, C: Clock, Z: Synchronization> Loan<'a, T, C, Z> {
    pub(super) fn acquire(
        h: &'a SessionHandle<T, C, Z>,
        owner: RequestId,
    ) -> Result<Self, LoanError> {
        h.shared.with(|s| {
            s.open().map_err(|source| LoanError::Admission { source })?;
            let r = s.records.get_mut(&owner).ok_or(LoanError::RequestEnded {
                source: RequestEndedError,
            })?;
            r.in_flight = r.in_flight.checked_add(1).ok_or(LoanError::Exhausted {
                source: ExhaustedError,
            })?;
            Ok(Self { h, owner })
        })
    }
}
impl<T: Transport, C: Clock, Z: Synchronization> Drop for Loan<'_, T, C, Z> {
    fn drop(&mut self) {
        self.h.change(|s, e| {
            if let Some(r) = s.records.get_mut(&self.owner) {
                r.in_flight -= 1;
                if r.in_flight == 0 && r.phase == Phase::Finishing {
                    s.kick(e)
                }
            }
        })
    }
}

#[test]
fn reservation_failures_precede_header_writes() {
    assert_eq!(
        LoanError::Admission {
            source: AdmissionError::NotReady
        }
        .opening::<!>(),
        OpenSubgroupError::Admission {
            source: AdmissionError::NotReady
        },
    );
    assert_eq!(
        LoanError::RequestEnded {
            source: RequestEndedError
        }
        .opening::<!>(),
        OpenSubgroupError::RequestEnded {
            source: RequestEndedError
        },
    );
    assert_eq!(
        LoanError::Exhausted {
            source: ExhaustedError
        }
        .opening::<!>(),
        OpenSubgroupError::Exhausted {
            source: ExhaustedError
        },
    );
}

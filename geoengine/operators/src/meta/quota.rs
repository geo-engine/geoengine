use crate::{engine::ProcessingGraphOperatorPath, util::Result};
use async_trait::async_trait;
use tokio::sync::mpsc::UnboundedSender;
use uuid::Uuid;

/// An Id for a computation used for quota tracking
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputationUnit {
    pub user: Uuid,
    pub processing_graph: Uuid,
    pub computation: Uuid,
    pub operator_name: &'static str,
    pub operator_path: ProcessingGraphOperatorPath,
    pub data: Option<String>,
    /// The quota units of this work
    pub count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuotaMessage {
    ComputationUnit(ComputationUnit),
    Flush,
}

impl From<ComputationUnit> for QuotaMessage {
    fn from(value: ComputationUnit) -> Self {
        Self::ComputationUnit(value)
    }
}

/// This type holds a [`Sender`] to a channel that is used to track the computation units.
/// It is passed to the [`StreamStatisticsAdapter`] via the [`QueryContext`].
#[derive(Clone)]
pub struct QuotaTracking {
    quota_sender: UnboundedSender<QuotaMessage>,
    user: Uuid,
    processing_graph: Uuid,
    computation: Uuid,
}

impl QuotaTracking {
    pub fn new(
        quota_sender: UnboundedSender<QuotaMessage>,
        user: Uuid,
        processing_graph: Uuid,
        computation: Uuid,
    ) -> Self {
        Self {
            quota_sender,
            user,
            processing_graph,
            computation,
        }
    }

    pub fn work_unit_done(
        &self,
        operator_name: &'static str,
        operator_path: ProcessingGraphOperatorPath,
        data: Option<String>,
        count: u64,
    ) {
        let _ = self
            .quota_sender
            .send(QuotaMessage::ComputationUnit(ComputationUnit {
                user: self.user,
                processing_graph: self.processing_graph,
                computation: self.computation,
                operator_name,
                operator_path,
                data,
                count,
            })); // ignore the Result because the quota receiver should never close the receiving end of the channel
    }
}

#[async_trait]
pub trait QuotaCheck {
    /// checks if the quota is available and if not, returns an error
    async fn ensure_quota_available(&self) -> Result<()>;
}

pub type QuotaChecker = Box<dyn QuotaCheck + Send + Sync>;

// Flat Prost declarations corresponding to proto/sbis_manual_review.proto.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ReviewRequest {
    #[prost(string, tag="1")]
    pub request_id: String,
    #[prost(string, tag="2")]
    pub job_id: String,
    #[prost(string, tag="3")]
    pub document_type: String,
    #[prost(uint64, tag="4")]
    pub assigned_user_id: u64,
    #[prost(string, tag="5")]
    pub filename: String,
    #[prost(bytes="vec", tag="6")]
    pub original_document: Vec<u8>,
    #[prost(string, tag="7")]
    pub source_sha256: String,
    #[prost(string, tag="8")]
    pub recognized_fields_json: String,
    #[prost(string, tag="9")]
    pub reason: String,
    #[prost(uint64, tag="10")]
    pub source_revision: u64,
    #[prost(string, tag="11")]
    pub title_suffix: String,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ReviewEvent {
    #[prost(string, tag="1")]
    pub request_id: String,
    #[prost(string, tag="2")]
    pub event_id: String,
    #[prost(string, tag="3")]
    pub kind: String,
    #[prost(string, tag="4")]
    pub review_id: String,
    #[prost(string, tag="5")]
    pub job_id: String,
    #[prost(uint64, tag="6")]
    pub source_revision: u64,
    #[prost(string, tag="7")]
    pub source_sha256: String,
    #[prost(string, tag="8")]
    pub document_type: String,
    #[prost(uint64, tag="9")]
    pub editor_user_id: u64,
    #[prost(string, tag="10")]
    pub corrected_fields_json: String,
    #[prost(string, tag="11")]
    pub comment: String,
    #[prost(string, tag="12")]
    pub url: String,
    #[prost(string, tag="13")]
    pub decision: String,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ReviewReceipt {
    #[prost(string, tag="1")]
    pub request_id: String,
    #[prost(string, tag="2")]
    pub event_id: String,
    #[prost(string, tag="3")]
    pub review_id: String,
    #[prost(string, tag="4")]
    pub source_sha256: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ReviewReclassifyResult {
    #[prost(string, tag="1")]
    pub request_id: String,
    #[prost(string, tag="2")]
    pub event_id: String,
    #[prost(string, tag="3")]
    pub review_id: String,
    #[prost(string, tag="4")]
    pub source_sha256: String,
    #[prost(string, tag="5")]
    pub target_type: String,
    #[prost(string, tag="6")]
    pub recognized_fields_json: String,
    #[prost(string, tag="7")]
    pub error: String,
    #[prost(uint64, tag="8")]
    pub source_revision: u64,
    #[prost(uint64, tag="9")]
    pub existing_contract_item_id: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ReviewFinalResult {
    #[prost(string, tag="1")]
    pub request_id: String,
    #[prost(string, tag="2")]
    pub decision_event_id: String,
    #[prost(string, tag="3")]
    pub review_id: String,
    #[prost(string, tag="4")]
    pub source_sha256: String,
    #[prost(uint64, tag="5")]
    pub source_revision: u64,
    #[prost(string, tag="6")]
    pub document_type: String,
    #[prost(string, tag="7")]
    pub status: String,
    #[prost(uint64, tag="8")]
    pub entity_type_id: u64,
    #[prost(uint64, tag="9")]
    pub item_id: u64,
    #[prost(string, tag="10")]
    pub error: String,
}

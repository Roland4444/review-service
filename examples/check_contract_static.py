"""Static source-level guard checks, no claim of Rust compilation."""
from pathlib import Path
import re
r=Path(__file__).resolve().parents[1]
proto=(r/'proto/sbis_manual_review.proto').read_text()
wire=(r/'src/wire.rs').read_text()
for name,body in re.findall(r'message (\w+) \{(.*?)\}',proto,re.S):
    rb=re.search(r'pub struct '+name+r' \{(.*?)\}',wire,re.S)[1]
    declared={}
    for t,k,n in re.findall(r'^\s*(string|uint64|bytes) (\w+) = (\d+)(?:\s*\[[^\]]+\])?;',body,re.M):
        declared[k]=int(n)
        assert re.search(r'#\[prost\('+('bytes="vec"' if t=='bytes' else t)+r', tag="'+n+r'"\)\]\s*pub '+k+r':',rb), (name,k,n)
    assert len(declared)==len(re.findall(r'#\[prost\(',rb)),name
    assert len(set(declared.values()))==len(declared)
main=(r/'src/main.rs').read_text()
broker=(r/'src/broker.rs').read_text()
sql=(r/'src/schema.sql').read_text()
assert 'WHERE assigned_user_id=' not in main and 'AND assigned_user_id=' not in main
assert 'require_reviewer(a,uid)?;Ok(uid)' in main
assert 'WHERE id=$4 AND version=$5 AND state=\'OPEN\'' in main
assert 'NOT_DOCUMENT' in main and 'title_suffix' in sql
assert 'basic_consume(' in broker and 'basic_get(' not in broker
assert 'assigned_user_id >= 0' in sql and 'title_suffix = 11;' in proto
print('PASS: Protobuf/Prost tags, shared access predicates, version guard, queue consume, schema migration (static only)')

assert 'RECLASSIFY_PENDING' in sql and 'review_reclass_results' in sql
assert 'selected_type' in sql and 'COALESCE(selected_type,document_type)' in main
assert 'ReviewReclassifyResult' in broker and 'state=\'RECLASSIFY_PENDING\'' in broker
assert 'document_type:r.document_type' in main
assert 'filename*=UTF-8' in main and 'CONTENT_LENGTH' in main and 'CONTENT_DISPOSITION' in main
assert 'value="download"' in main and 'value="preview"' in main
print("PASS: reclassification result route, versioned state, immutable source type and explicit download (static only)")

assert 'existing_contract_item_id = 9;' in proto
assert 'resolved_item_id bigint' in sql and "'DUPLICATE'" in sql
assert 'r.existing_contract_item_id>i64::MAX as u64' in broker
assert "length(btrim(title_suffix)) BETWEEN 1 AND 100" in broker
assert 'state=$10,resolved_item_id=$11' in broker
assert 'r.state=="DUPLICATE"' in main and '/crm/type/1140/details/' in main
print("PASS: existing contract result, positive ID guard, test-only scope, terminal state and existing-card link (static only)")

final=(r/'src/final_result.rs').read_text()
assert 'ReviewFinalResult::decode' in broker and 'final_result::commit' in broker
assert 'FOR UPDATE' in final and 'old==hash' in final and 'valid_outcome(&r,&event)' in final
assert final.index('tx.commit().await?') < final.index('live::changed(a,id)')
assert sql.count('ADD CONSTRAINT reviews_state_check')==1
assert all("'"+state+"'" in sql for state in ['CREATED','EXISTING','NOT_DOCUMENT','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN'])
assert 'resolved_entity_type_id' in sql and 'final_payload_sha256' in sql
assert 'version=version+1' in final and 'finalized_at=now()' in final
assert 'r.corrected_fields.as_ref().unwrap_or(&r.initial_fields).to_string()' not in main
print("PASS: terminal-result route, identity/duplicate guards, commit-before-push, restart-safe migration and UI (static only)")

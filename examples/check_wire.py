"""Offline schema/Prost tag cross-check; optional Python protobuf dependency."""
from pathlib import Path
import re, hashlib
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
root=Path(__file__).resolve().parents[1]
proto=(root/'proto/sbis_manual_review.proto').read_text();rust=(root/'src/wire.rs').read_text()
f=descriptor_pb2.FileDescriptorProto(name='review.proto',package='relits.sbis.review.v1',syntax='proto3')
for name,body in re.findall(r'message (\w+) \{(.*?)\}',proto,re.S):
    m=f.message_type.add(name=name)
    rb=re.search(r'pub struct '+name+r' \{(.*?)\}',rust,re.S)[1]
    for t,k,n in re.findall(r'^\s*(string|uint64|bytes) (\w+) = (\d+)(?:\s*\[[^\]]+\])?;',body,re.M):
        x=m.field.add(name=k,number=int(n),label=1,type={'string':9,'uint64':4,'bytes':12}[t])
        assert re.search(r'#\[prost\('+('bytes="vec"' if t=='bytes' else t)+r', tag="'+n+r'"\)\]\s*pub '+k+r':',rb), (name,k,n)
p=descriptor_pool.DescriptorPool();p.Add(f)
def cls(n):return message_factory.GetMessageClass(p.FindMessageTypeByName(f.package+'.'+n))
b=b'%PDF-test';h=hashlib.sha256(b).hexdigest();r=cls('ReviewRequest')(request_id='j--review-1',job_id='j',document_type='invoice',filename='test.pdf',original_document=b,source_sha256=h,recognized_fields_json='{}',reason='test',source_revision=1,title_suffix='[THREE-DAY-TEST]')
assert r.assigned_user_id==0 and r.title_suffix=='[THREE-DAY-TEST]'
assert cls('ReviewRequest').FromString(r.SerializeToString())==r
e=cls('ReviewEvent')(request_id=r.request_id,event_id=r.request_id+'--decision',kind='DECISION',review_id='00000000-0000-4000-8000-000000000001',job_id=r.job_id,source_revision=1,source_sha256=h,document_type='invoice',editor_user_id=1,corrected_fields_json='{}',comment='test',decision='CONFIRMED')
assert cls('ReviewEvent').FromString(e.SerializeToString())==e
ack=cls('ReviewReceipt')(request_id=r.request_id,event_id=e.event_id,review_id=e.review_id,source_sha256=h)
assert cls('ReviewReceipt').FromString(ack.SerializeToString())==ack
print('PASS: all three message schema/tag checks and Python Protobuf roundtrips (not Rust/SBCL execution)')

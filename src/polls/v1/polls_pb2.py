"""Generated protocol buffer code."""
from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import runtime_version as _runtime_version
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder
_runtime_version.ValidateProtobufRuntimeVersion(
    _runtime_version.Domain.PUBLIC,
    5,
    27,
    2,
    '',
    'polls/v1/polls.proto'
)

_sym_db = _symbol_database.Default()




DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(b'\n\x14polls/v1/polls.proto\x12\x08polls.v1\"{\n\x11\x43reatePollRequest\x12\x17\n\x0fidempotency_key\x18\x01 \x01(\t\x12\x10\n\x08owner_id\x18\x02 \x01(\x05\x12\x10\n\x08question\x18\x03 \x01(\t\x12\x0f\n\x07options\x18\x04 \x03(\t\x12\x18\n\x10\x65nds_at_epoch_ms\x18\x05 \x01(\x03\"%\n\x12\x43reatePollResponse\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\"F\n\x0f\x43\x61stVoteRequest\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\x12\x0f\n\x07user_id\x18\x02 \x01(\x05\x12\x11\n\toption_id\x18\x03 \x01(\x05\"8\n\x10\x43\x61stVoteResponse\x12$\n\x06status\x18\x01 \x01(\x0e\x32\x14.polls.v1.VoteStatus\"$\n\x11GetResultsRequest\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\"O\n\x0cOptionResult\x12\x11\n\toption_id\x18\x01 \x01(\x05\x12\x0c\n\x04text\x18\x02 \x01(\t\x12\r\n\x05votes\x18\x03 \x01(\x03\x12\x0f\n\x07percent\x18\x04 \x01(\x01\"\x80\x01\n\x12GetResultsResponse\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\x12\x13\n\x0btotal_votes\x18\x02 \x01(\x03\x12\'\n\x07options\x18\x03 \x03(\x0b\x32\x16.polls.v1.OptionResult\x12\x1b\n\x13\x63ounted_at_epoch_ms\x18\x04 \x01(\x03\"2\n\x0eGetPollRequest\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\x12\x0f\n\x07user_id\x18\x02 \x01(\x05\"\x95\x01\n\x0fGetPollResponse\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\x12\x10\n\x08owner_id\x18\x02 \x01(\x05\x12\x10\n\x08question\x18\x03 \x01(\t\x12\x0f\n\x07options\x18\x04 \x03(\t\x12\x18\n\x10\x65nds_at_epoch_ms\x18\x05 \x01(\x03\x12\x0c\n\x04open\x18\x06 \x01(\x08\x12\x14\n\x0cmy_option_id\x18\x07 \x01(\x05\"4\n\x10\x43losePollRequest\x12\x0f\n\x07poll_id\x18\x01 \x01(\x05\x12\x0f\n\x07user_id\x18\x02 \x01(\x05\"-\n\x11\x43losePollResponse\x12\x18\n\x10\x65nds_at_epoch_ms\x18\x01 \x01(\x03*d\n\nVoteStatus\x12\x1b\n\x17VOTE_STATUS_UNSPECIFIED\x10\x00\x12\x18\n\x14VOTE_STATUS_ACCEPTED\x10\x01\x12\x1f\n\x1bVOTE_STATUS_ALREADY_COUNTED\x10\x02\x32\xe8\x02\n\x0bPollService\x12G\n\nCreatePoll\x12\x1b.polls.v1.CreatePollRequest\x1a\x1c.polls.v1.CreatePollResponse\x12\x41\n\x08\x43\x61stVote\x12\x19.polls.v1.CastVoteRequest\x1a\x1a.polls.v1.CastVoteResponse\x12G\n\nGetResults\x12\x1b.polls.v1.GetResultsRequest\x1a\x1c.polls.v1.GetResultsResponse\x12>\n\x07GetPoll\x12\x18.polls.v1.GetPollRequest\x1a\x19.polls.v1.GetPollResponse\x12\x44\n\tClosePoll\x12\x1a.polls.v1.ClosePollRequest\x1a\x1b.polls.v1.ClosePollResponseb\x06proto3')

_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, 'polls.v1.polls_pb2', _globals)
if not _descriptor._USE_C_DESCRIPTORS:
  DESCRIPTOR._loaded_options = None
  _globals['_VOTESTATUS']._serialized_start=883
  _globals['_VOTESTATUS']._serialized_end=983
  _globals['_CREATEPOLLREQUEST']._serialized_start=34
  _globals['_CREATEPOLLREQUEST']._serialized_end=157
  _globals['_CREATEPOLLRESPONSE']._serialized_start=159
  _globals['_CREATEPOLLRESPONSE']._serialized_end=196
  _globals['_CASTVOTEREQUEST']._serialized_start=198
  _globals['_CASTVOTEREQUEST']._serialized_end=268
  _globals['_CASTVOTERESPONSE']._serialized_start=270
  _globals['_CASTVOTERESPONSE']._serialized_end=326
  _globals['_GETRESULTSREQUEST']._serialized_start=328
  _globals['_GETRESULTSREQUEST']._serialized_end=364
  _globals['_OPTIONRESULT']._serialized_start=366
  _globals['_OPTIONRESULT']._serialized_end=445
  _globals['_GETRESULTSRESPONSE']._serialized_start=448
  _globals['_GETRESULTSRESPONSE']._serialized_end=576
  _globals['_GETPOLLREQUEST']._serialized_start=578
  _globals['_GETPOLLREQUEST']._serialized_end=628
  _globals['_GETPOLLRESPONSE']._serialized_start=631
  _globals['_GETPOLLRESPONSE']._serialized_end=780
  _globals['_CLOSEPOLLREQUEST']._serialized_start=782
  _globals['_CLOSEPOLLREQUEST']._serialized_end=834
  _globals['_CLOSEPOLLRESPONSE']._serialized_start=836
  _globals['_CLOSEPOLLRESPONSE']._serialized_end=881
  _globals['_POLLSERVICE']._serialized_start=986
  _globals['_POLLSERVICE']._serialized_end=1346

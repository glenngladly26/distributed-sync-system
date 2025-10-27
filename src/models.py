from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from enum import Enum

# Model untuk lock/release dari klien
class ClientOperation(str, Enum):
    ACQUIRE = "acquire"
    RELEASE = "release"

class LockMode(str, Enum):
    SHARED = "shared"
    EXCLUSIVE = "exclusive"

class ClientRequestPayload(BaseModel):
    op: ClientOperation
    lock_name: str
    client_id: str
    mode: Optional[LockMode] = None

# Model untuk RPC internal Raft
class RequestVotePayload(BaseModel):
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int

class AppendEntriesPayload(BaseModel):
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[Dict[str, Any]]
    leader_commit: int
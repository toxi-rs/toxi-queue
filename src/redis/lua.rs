//! The Lua the Redis backend runs.
//!
//! Every change that touches more than one key goes through one of these,
//! so there is no instant at which a job is in neither the queue nor the
//! in-flight hash. The keys are the same nine for every script:
//!
//! ```text
//!   1 ready zset      2 in-flight hash   3 leases zset
//!   4 attempts hash   5 payload hash     6 scheduled zset
//!   7 sequence        8 dead letter      9 failure log
//! ```
//!
//! Ready jobs are a sorted set scored on `-priority`, and the member is
//! `<sequence>:<id>` zero padded, so Redis breaks a tie between two members
//! of equal score in the order they were enqueued. Jobs that are not due
//! yet sit in a second sorted set scored on when they become due.
//!
//! Nothing here re-encodes a job. `cjson` is read-only on the wrapper:
//! decoding and encoding it again would turn an empty array in the payload
//! into an empty object and quietly rewrite the user's job.

/// Prepended to every script. `place` is the only way a job gets onto the
/// queue, so priority and the due time are honoured wherever it is called
/// from.
const PRELUDE: &str = r#"
local function id_of(member)
  return string.sub(member, 22)
end

local function member_for(id)
  return string.format('%020d:%s', redis.call('INCR', KEYS[7]), id)
end

local function place(member, payload, now)
  local prio, due = 0, 0
  local ok, decoded = pcall(cjson.decode, payload)
  if ok and type(decoded) == 'table' then
    if type(decoded['priority']) == 'number' then prio = decoded['priority'] end
    if type(decoded['scheduled_at']) == 'number' then due = decoded['scheduled_at'] * 1000 end
  end
  if due > now then
    redis.call('ZREM', KEYS[1], member)
    redis.call('ZADD', KEYS[6], due, member)
  else
    redis.call('ZREM', KEYS[6], member)
    redis.call('ZADD', KEYS[1], -prio, member)
  end
end

-- Everything the queue holds about one job, gone.
local function forget(id)
  local member = redis.call('HGET', KEYS[2], id)
  if member then
    redis.call('ZREM', KEYS[1], member)
    redis.call('ZREM', KEYS[6], member)
  end
  redis.call('HDEL', KEYS[2], id)
  redis.call('ZREM', KEYS[3], id)
  redis.call('HDEL', KEYS[4], id)
  redis.call('HDEL', KEYS[5], id)
end
"#;

const ENQUEUE: &str = r#"
local id, payload, now = ARGV[1], ARGV[2], tonumber(ARGV[3])
redis.call('HSET', KEYS[5], id, payload)
place(member_for(id), payload, now)
return 1
"#;

/// Promote whatever has come due, take the first job, and record the lease
/// in the same step, so a crash between the two cannot happen and take the
/// job with it.
const DEQUEUE: &str = r#"
local now = tonumber(ARGV[1])

local due = redis.call('ZRANGEBYSCORE', KEYS[6], '-inf', now, 'LIMIT', 0, 100)
for _, member in ipairs(due) do
  local payload = redis.call('HGET', KEYS[5], id_of(member))
  redis.call('ZREM', KEYS[6], member)
  if payload then place(member, payload, now) end
end

while true do
  local popped = redis.call('ZPOPMIN', KEYS[1])
  if #popped == 0 then return false end
  local member = popped[1]
  local id = id_of(member)
  local payload = redis.call('HGET', KEYS[5], id)
  -- No payload means the job was accounted for while its member sat in the
  -- queue. Drop the member and keep looking.
  if payload then
    redis.call('HSET', KEYS[2], id, member)
    redis.call('ZADD', KEYS[3], now, id)
    return {payload, redis.call('HINCRBY', KEYS[4], id, 1)}
  end
end
"#;

/// Count the attempt against the limit the job carries, and either retire
/// it or put it back where it was. Returns 1 if it was retired.
///
/// `ARGV[5]` caps the failure log, and 0 turns it off.
const FAIL: &str = r#"
local id, err, now, at, cap = ARGV[1], ARGV[2], tonumber(ARGV[3]), ARGV[4], tonumber(ARGV[5])
local payload = redis.call('HGET', KEYS[5], id)
-- -1 so the caller can tell a missing job from a requeued one
if not payload then return -1 end

local attempts = tonumber(redis.call('HGET', KEYS[4], id)) or 0
local max = 0
local ok, decoded = pcall(cjson.decode, payload)
if ok and type(decoded) == 'table' and type(decoded['max_retries']) == 'number' then
  max = decoded['max_retries']
end

if attempts >= max then
  redis.call('LPUSH', KEYS[8],
    '{"attempts":' .. attempts ..
    ',"error":' .. cjson.encode(err) ..
    ',"job":' .. payload .. '}')
  forget(id)
  return 1
end

local member = redis.call('HGET', KEYS[2], id)
redis.call('HDEL', KEYS[2], id)
redis.call('ZREM', KEYS[3], id)
-- Trimmed in the same call that writes it, so the log cannot outgrow the
-- cap even between two failures.
if cap > 0 then
  redis.call('LPUSH', KEYS[9],
    '{"job_id":' .. cjson.encode(id) ..
    ',"error":' .. cjson.encode(err) ..
    ',"failed_at":' .. cjson.encode(at) .. '}')
  redis.call('LTRIM', KEYS[9], 0, cap - 1)
end
place(member or member_for(id), payload, now)
return 0
"#;

/// The caller holds the wrapper, so its copy wins, and the job goes back to
/// the position it was taken from rather than to the back of the queue.
const RETRY: &str = r#"
local id, payload, now = ARGV[1], ARGV[2], tonumber(ARGV[3])
local member = redis.call('HGET', KEYS[2], id)
redis.call('HDEL', KEYS[2], id)
redis.call('ZREM', KEYS[3], id)
redis.call('HSET', KEYS[5], id, payload)
place(member or member_for(id), payload, now)
return 1
"#;

const FORGET: &str = r#"
forget(ARGV[1])
return 1
"#;

const BURY: &str = r#"
redis.call('LPUSH', KEYS[8], ARGV[2])
forget(ARGV[1])
return 1
"#;

const RECLAIM: &str = r#"
local cutoff, now = tonumber(ARGV[1]), tonumber(ARGV[2])
local moved = 0
for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', cutoff)) do
  local member = redis.call('HGET', KEYS[2], id)
  local payload = redis.call('HGET', KEYS[5], id)
  redis.call('ZREM', KEYS[3], id)
  redis.call('HDEL', KEYS[2], id)
  if member and payload then
    place(member, payload, now)
    moved = moved + 1
  end
end
return moved
"#;

/// The compiled scripts, each with the prelude in front of it.
pub(super) struct Scripts {
    pub enqueue: redis::Script,
    pub dequeue: redis::Script,
    pub fail: redis::Script,
    pub retry: redis::Script,
    pub forget: redis::Script,
    pub bury: redis::Script,
    pub reclaim: redis::Script,
}

fn script(body: &str) -> redis::Script {
    redis::Script::new(&format!("{PRELUDE}{body}"))
}

impl Scripts {
    pub(super) fn new() -> Self {
        Self {
            enqueue: script(ENQUEUE),
            dequeue: script(DEQUEUE),
            fail: script(FAIL),
            retry: script(RETRY),
            forget: script(FORGET),
            bury: script(BURY),
            reclaim: script(RECLAIM),
        }
    }
}

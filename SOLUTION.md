# Flux Capacitor -- Solution

## Score Results

| Run | Approach | Messages | Total Points |
|-----|----------|----------|-------------|
| Baseline | pass-through | 899 | **1,917** |
| Optimized 1 | ticker 10ms | 879 | 151,310 |
| Optimized 2 | ticker 10ms | 857 | 136,873 |
| Optimized 3 | ticker 10ms | 861 | 154,064 |
| Optimized 4 | ticker 10ms | 885 | 155,128 |
| Optimized 5 | ticker 10ms | 878 | 165,757 |
| Final 1 | is_empty pacing | 895 | 179,353 |
| Final 2 | is_empty pacing | 899 | 178,979 |
| Final 3 | is_empty pacing | 893 | 178,208 |
| Final 4 | is_empty pacing | 894 | 172,660 |
| Final 5 | is_empty pacing | 896 | 175,068 |

**Best score: 179,353** &middot; **Median score: 178,208** &middot; **~93x improvement** over baseline

## Batching Bug -- Confirmed

`MessageWrapperEnum::from_bytes` calls `MessageEnum::from_bytes` which calls `bincode::deserialize` (v1). Bincode v1 silently ignores trailing bytes on slice deserialization. The transmitter concatenates multiple serialized `MessageEnum` values into one `Vec<u8>` buffer, but the sink only ever decodes the first one. Evidence:

- The baseline pass-through floods the transmitter with ~35,000 source messages per second, yet the sink reports exactly ~100 `received` per second -- one per 10ms transmitter batch.
- The optimized runs send one message per transmitter consumption cycle and the sink counts match exactly (0 invalid, 0 duplicates).

Additionally, the transmitter has a secondary bug: when a message does not fit the 4096-byte buffer, it `break`s out of the drain loop, but the message has already been `try_recv()`'d from the channel and is silently dropped.

## Strategy Explanation

The system is a **one-message-per-10ms scheduling problem**. Since only the first serialized message per transmitter batch reaches the sink, the entire optimization reduces to: *on each ~10ms opportunity, choose the single message that maximizes predicted sink score*.

### Key scoring rules exploited

1. **8x multiplier** -- when the last 3 accepted types are all different, the multiplier doubles from 4x to 8x. A strict red/yellow/blue rotation produces 8x on every message after warm-up.
2. **2x penalty avoidance** -- three same-type in a row halves the multiplier. The fallback logic explicitly skips types that would trigger this.
3. **Value maximization** -- within each type slot, the scheduler picks the highest `points_value` candidate from bounded queues that accumulate over time.
4. **Dependency chain bonus** -- children whose parents are in accepted history contribute a growing `dependency_length`. The scheduler prefers children over roots when predicted score is equal or better, preserving chains where possible.

### Architecture

- **`SinkModel`** (`src/sink_model.rs`) exactly mirrors the sink's `PointsManager` + global duplicate `HashSet`, providing `predict_score` (read-only) and `accept` (mutating) operations.
- **Three per-type queues** for **roots** (no parent), **ready children** (parent in accepted history), and **waiting children** (keyed by parent signature, promoted on acceptance).
- **`tx.is_empty()` pacing** replaces a fixed timer -- Processing sends the next message only after the transmitter has consumed the previous one, naturally synchronizing to 1 message per transmitter tick with near-zero waste.

### Warm-up sequence

The first two messages get only 4x (not enough history for the 3-distinct bonus). The scheduler deliberately sends low-value types first (red, then yellow) so the first 8x tick lands on blue, the highest-value type.

### Eviction

Bounded queues (64 roots/type, 256 ready children/type, 16k waiting total) with sort-and-truncate eviction keep only the highest `points_value` candidates. Eviction runs once per scheduling cycle, not per ingestion.

## Bugs Found in Read-Only Constraints

1. **Batching deserialization bug** (`types.rs:86-88`): `MessageWrapperEnum::from_bytes` decodes exactly one `MessageEnum` from the byte buffer, discarding all trailing serialized messages. This makes the transmitter's multi-message concatenation futile.

2. **Transmitter drops overflow messages** (`transmitter.rs:25-33`): Messages that don't fit the 4096-byte buffer are lost -- `try_recv()` has already consumed them from the channel, but the `break` discards them without re-queuing.

3. **PointsManager duplicate check is dead code** (`points.rs:33-41`): The check `filter(|id| *id == message.get_signature()).count() > 1` tests whether the signature appears more than once in recent history *before* being added. Since the outer `Sink` rejects actual duplicates via its `HashSet` before calling `get_message_points`, this branch can never fire.

4. **PointsManager misleading variable names** (`points.rs:51`): The variable `last_two` actually collects 3 elements (`take(3)`), not 2.

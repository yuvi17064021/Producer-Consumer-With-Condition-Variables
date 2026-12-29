# Producer-Consumer With Condition Variables

Implement `BoundedBuffer`, a fixed-capacity FIFO of `long long` for concurrent producers and consumers. Producers block when it is full, consumers block when it is empty, and `close()` shuts it down.

The correct solution is short. The usual mistakes are the lost wakeup, an `if` where a `while` is needed, a notify aimed at the wrong side, and a shutdown that strands a sleeping consumer.

## Problem Statement

The interface:

- `explicit BoundedBuffer(std::size_t capacity)`: at most `capacity` buffered elements. `capacity >= 1`.
- `bool put(long long value)`: blocks while the buffer is full and not closed. Returns `true` once enqueued; returns `false` (without enqueuing) if the buffer is closed, including when `close()` arrives while blocked.
- `std::optional<long long> take()`: blocks while the buffer is empty and not closed. Returns the oldest element; after `close()`, keeps returning buffered elements until the buffer is drained, then returns `std::nullopt` to every caller, forever.
- `void close()`: idempotent. Wakes all blocked producers and consumers so they can observe the shutdown.

### Requirements

The judge cannot see some of them, but follow all of them:

1. One mutex and two condition variables (space-available and data-available), each waited on inside a predicate loop. A bare `wait()` guarded by an `if` is wrong on every platform: spurious wakeups are permitted by the standard, and a woken thread may find another thread took its element first.
2. No busy-waiting anywhere: no spinning on a flag, no `sleep_for` polling, no yield loops. Blocked threads must consume no CPU.
3. FIFO exactly: no element lost, duplicated, or reordered.

## Examples

```cpp
[]{
    BoundedBuffer buffer(16);
    std::thread producer([&buffer] {
        for (long long i = 0; i < 100000; ++i) buffer.put(i);
        buffer.close();
    });
    long long count = 0, violations = 0, next = 0;
    while (auto v = buffer.take()) {
        if (*v != next) ++violations;
        ++next;
        ++count;
    }
    producer.join();
    return std::pair<long long, long long>(count, violations);
}()
// (100000, 0)  (100k values squeezed through 16 slots, in exact order)

[]{ BoundedBuffer buffer(8); std::vector<long long> out; out.push_back(buffer.put(5)); out.push_back(buffer.put(6)); out.push_back(buffer.put(7)); buffer.close(); out.push_back(buffer.put(8)); out.push_back(buffer.take().value_or(-1)); out.push_back(buffer.take().value_or(-1)); out.push_back(buffer.take().value_or(-1)); out.push_back(buffer.take().has_value()); return out; }()
// [1, 1, 1, 0, 5, 6, 7, 0]  (close rejects new puts but drains what was accepted)
```

## Constraints

- Up to 3 threads (tests use one producer with one or two consumers) and 10⁵ items per test; one test forces every element through a 2-slot buffer.
- A `take()` blocked on an empty buffer when `close()` fires must wake and return `std::nullopt`, not sleep forever: fold the closed flag into the wait predicate.
- The judge measures results after all threads join (counts, sums, per-consumer ordering), which are invariant under interleavings. It cannot detect a busy-wait or an `if`-instead-of-`while` that this scheduler happened to forgive; the editorial covers the bugs the judge cannot see, and ThreadSanitizer plus code review is how they are caught in practice.

## Solution (C++)

```cpp
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>
#include <queue>

using namespace std;

// Classic bounded buffer: one mutex, two condition variables, a closed
// flag. put blocks while full (false once closed); take blocks while empty
// and open, drains after close, then returns nullopt; close wakes all
// waiters on both condition variables.
class BoundedBuffer {
private:
    // Your state here.
    int m_capacity;
    bool m_close;
    queue<long long> m_buffer;

    mutex mtx;
    condition_variable cv_not_full;
    condition_variable cv_not_empty;
public:
    explicit BoundedBuffer(int capacity) {
        // Your code here.
        m_capacity=capacity;
        m_close=false;
    }

    bool put(long long value) {
        // Your code here: predicate loop on the space-available CV.
        // lock
        unique_lock<mutex> lock(mtx);

        // wait while it's full
        while(!m_close && m_buffer.size()>=m_capacity)
            cv_not_full.wait(lock);
        
        // do the operation
        if(m_close)
            return false;
        m_buffer.push(value);

        // unlock
        lock.unlock();

        // notify all consumers that it has something.
        cv_not_empty.notify_all();
        return true;
    }

    optional<long long> take() {
        // Your code here: predicate loop on the data-available CV.
        // Remember: closed does not mean empty.

        // lock
        unique_lock<mutex> lock(mtx);

        // wait while it's empty
        while(!m_close && m_buffer.empty())
            cv_not_empty.wait(lock);

        // do the operation
        if(m_close && m_buffer.empty())
            return nullopt;
        long long val = m_buffer.front();
        m_buffer.pop();

        // unlock
        lock.unlock();

        // notify all producers that it's not full.
        cv_not_full.notify_all();
        return val;
    }

    void close() {
        // Your code here: set the flag under the lock, then notify_all
        // on both condition variables.

        // lock
        unique_lock<mutex> lock(mtx); 

        // do the operation
        m_close=true;

        // unlock
        lock.unlock();

        // notify all producers and consumers
        cv_not_full.notify_all();
        cv_not_empty.notify_all();
    }

};
```

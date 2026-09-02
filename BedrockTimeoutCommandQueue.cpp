#include <BedrockTimeoutCommandQueue.h>
#include <BedrockMetrics.h>

void BedrockTimeoutCommandQueue::_recordDepth(const string& operation) {
    GlobalRecordMetric(Metric{.name = "bedrock.syncThreadQueue." + operation, .type = MetricType::Counter, .value = 1});
    uint64_t sequence;
    uint64_t nextSequence;
    size_t depth;
    do {
        sequence = _metricSequence.load();
        depth = _metricDepth.load();
        nextSequence = _metricSequence.load();
    } while (sequence != nextSequence);
    GlobalRecordMetric(Metric{.name = "bedrock.syncThreadQueue.depth", .type = MetricType::Gauge, .value = depth});
}

const unique_ptr<BedrockCommand>& BedrockTimeoutCommandQueue::front() const {
    lock_guard<decltype(_queueMutex)> lock(_queueMutex);
    if (_queue.empty()) {
        throw out_of_range("No commands");
    }

    // has anything timed out?
    if (_timeoutMap.begin()->first < STimeNow()) {
        // first item has timed out, that's the effective front.
        return *(_timeoutMap.begin()->second);
    }
    return _queue.front();
}

void BedrockTimeoutCommandQueue::push(unique_ptr<BedrockCommand>&& rhs) {
    {
        lock_guard<decltype(_queueMutex)> lock(_queueMutex);

        // Add to the queue and timeout map.
        _queue.push_back(move(rhs));
        _queue.back()->startTiming(BedrockCommand::QUEUE_SYNC);

        // This is past-the-end, so we decrement it to point to the last element.
        auto lastIt = _queue.end();
        lastIt--;
        _timeoutMap.insert(make_pair((*lastIt)->timeout(), lastIt));

        _metricDepth++;
        _metricSequence++;

        // Write arbitrary buffer to the pipe so any subscribers will be awoken.
        // **NOTE: 1 byte so write is atomic.
        SASSERT(write(_pipeFD[1], "A", 1));
    }
    _recordDepth("enqueue");
}

unique_ptr<BedrockCommand> BedrockTimeoutCommandQueue::pop() {
    unique_ptr<BedrockCommand> item;
    {
        lock_guard<decltype(_queueMutex)> lock(_queueMutex);
        if (_queue.empty()) {
            throw out_of_range("No commands");
        }
        if (_timeoutMap.begin()->first < STimeNow()) {
            item = move(*(_timeoutMap.begin()->second));
            _queue.erase(_timeoutMap.begin()->second);
            _timeoutMap.erase(_timeoutMap.begin());
        } else {
            // We need to remove the reference in the timeout map for this item as well.
            auto firstCommandIt = _queue.begin();
            auto itPair = _timeoutMap.equal_range((*firstCommandIt)->timeout());
            for (auto it = itPair.first; it != itPair.second; it++) {
                if (it->second == firstCommandIt) {
                    // This one points at this command, remove it.
                    _timeoutMap.erase(it);
                    break;
                }
            }
            item = move(*firstCommandIt);
            _queue.pop_front();
        }
        item->stopTiming(BedrockCommand::QUEUE_SYNC);
        _metricDepth--;
        _metricSequence++;
    }

    _recordDepth("dequeue");
    return item;
}

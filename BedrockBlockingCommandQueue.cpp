#include <BedrockBlockingCommandQueue.h>

void BedrockBlockingCommandQueue::startTiming(unique_ptr<BedrockCommand>& command) {
    command->startTiming(BedrockCommand::QUEUE_BLOCKING);
}

void BedrockBlockingCommandQueue::stopTiming(unique_ptr<BedrockCommand>& command) {
    command->stopTiming(BedrockCommand::QUEUE_BLOCKING);
}

BedrockBlockingCommandQueue::BedrockBlockingCommandQueue() :
  BedrockCommandQueue(function<void(unique_ptr<BedrockCommand>&)>(startTiming),
                      function<void(unique_ptr<BedrockCommand>&)>(stopTiming), "bedrock.blockingQueue")
{ }

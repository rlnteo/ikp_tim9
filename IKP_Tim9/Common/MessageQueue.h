
#pragma once

#include "MessageList.h"
#include <stdint.h>
#include <stddef.h>
#include <winsock2.h>
#include <windows.h>

constexpr size_t QUEUE_NAME_SIZE = 32;

constexpr size_t DEFAULT_QUEUE_MEMORY_LIMIT =
128ULL * 1024 * 1024;

constexpr uint32_t MAX_MESSAGE_SIZE = 100 * 1024;

struct MessageQueue
{
    char name[QUEUE_NAME_SIZE];

    MessageList sentMessages;
    MessageList receivedMessages;

    uint32_t nextSequenceNumber;
    uint32_t nextExpectedSequence;
    uint32_t lastAcknowledgedSequence;
    uint32_t highestSentSequence;
    uint32_t lastProcessAcknowledgedSequence;
    uint32_t lastPeerAckSent;

    Message* nextToSend;

    size_t memoryLimit;

    bool processAttached;

    CRITICAL_SECTION lock;
};

bool IsValidQueueName(const char* name);

bool InitQueue(
    MessageQueue* queue,
    const char* name,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

bool IsQueueFull(
    const MessageQueue* queue,
    uint32_t size
);

void ClearQueue(MessageQueue* queue);

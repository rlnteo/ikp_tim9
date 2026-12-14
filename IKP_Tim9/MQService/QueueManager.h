
#pragma once

#include "../Common/QueueHashMap.h"

enum AttachResult
{
    ATTACH_SUCCESS,
    ATTACH_INVALID_NAME,
    ATTACH_ALREADY_ATTACHED,
    ATTACH_CREATION_FAILED
};

struct QueueManager
{
    QueueHashMap map;
    CRITICAL_SECTION lock;
    size_t memoryLimit;
    HANDLE sendEvent;
};

bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

MessageQueue* GetOrCreateQueue(
    QueueManager* manager,
    const char* queueName
);

AttachResult AttachProcess(
    QueueManager* manager,
    const char* queueName,
    MessageQueue** attachedQueue
);

void DetachProcess(MessageQueue* queue);

void ClearQueueManager(QueueManager* manager);

enum QueueSendResult
{
    QUEUE_SEND_SUCCESS,
    QUEUE_SEND_INVALID_MESSAGE,
    QUEUE_SEND_NOT_ATTACHED,
    QUEUE_SEND_FULL,
    QUEUE_SEND_FAILED
};

QueueSendResult EnqueueOutgoingMessage(
    MessageQueue* queue,
    const void* data,
    uint32_t size,
    uint32_t* sequenceNumber
);

enum QueueReceiveResult
{
    QUEUE_RECEIVE_SUCCESS,
    QUEUE_RECEIVE_DUPLICATE,
    QUEUE_RECEIVE_OUT_OF_ORDER,
    QUEUE_RECEIVE_INVALID,
    QUEUE_RECEIVE_FAILED
};

QueueReceiveResult StoreIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size
);

bool CopyOutgoingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize
);

bool AdvanceOutgoingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

size_t CollectQueues(
    QueueManager* manager,
    MessageQueue** queues,
    size_t capacity
);

bool CopyIncomingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize
);

bool AcknowledgeIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

bool AcknowledgeOutgoingMessages(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

uint32_t GetLastReceivedSequence(
    MessageQueue* queue
);

MessageQueue* GetExistingQueue(
    QueueManager* manager,
    const char* queueName
);

void ResetOutgoingMessages(
    QueueManager* manager
);

// Nove funkcije za slanje ACK-a

uint32_t GetPendingPeerAck(
    MessageQueue* queue
);

void MarkPeerAckSent(
    MessageQueue* queue,
    uint32_t sequence
);

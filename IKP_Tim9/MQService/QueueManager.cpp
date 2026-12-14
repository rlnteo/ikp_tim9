
#include "QueueManager.h"
#include <string.h>
#include "../Common/Protocol.h"

bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit)
{
    if (manager == nullptr || memoryLimit == 0)
        return false;

    InitHashMap(&manager->map);

    manager->memoryLimit = memoryLimit;
    manager->sendEvent = nullptr;

    InitializeCriticalSection(&manager->lock);

    return true;
}

MessageQueue* GetOrCreateQueue(
    QueueManager* manager,
    const char* queueName)
{
    if (manager == nullptr ||
        !IsValidQueueName(queueName))
    {
        return nullptr;
    }

    bool created = false;

    EnterCriticalSection(&manager->lock);

    MessageQueue* queue =
        FindQueue(&manager->map, queueName);

    if (queue == nullptr)
    {
        queue = InsertQueue(
            &manager->map,
            queueName,
            manager->memoryLimit
        );

        created = queue != nullptr;
    }

    LeaveCriticalSection(&manager->lock);

    if (created && manager->sendEvent != nullptr)
    {
        SetEvent(manager->sendEvent);
    }

    return queue;
}

AttachResult AttachProcess(
    QueueManager* manager,
    const char* queueName,
    MessageQueue** attachedQueue)
{
    if (attachedQueue == nullptr)
        return ATTACH_CREATION_FAILED;

    *attachedQueue = nullptr;

    if (manager == nullptr)
        return ATTACH_CREATION_FAILED;

    if (!IsValidQueueName(queueName))
        return ATTACH_INVALID_NAME;

    MessageQueue* queue =
        GetOrCreateQueue(manager, queueName);

    if (queue == nullptr)
        return ATTACH_CREATION_FAILED;

    EnterCriticalSection(&queue->lock);

    if (queue->processAttached)
    {
        LeaveCriticalSection(&queue->lock);

        return ATTACH_ALREADY_ATTACHED;
    }

    queue->processAttached = true;

    *attachedQueue = queue;

    LeaveCriticalSection(&queue->lock);

    return ATTACH_SUCCESS;
}

void DetachProcess(MessageQueue* queue)
{
    if (queue == nullptr)
        return;

    EnterCriticalSection(&queue->lock);

    queue->processAttached = false;

    LeaveCriticalSection(&queue->lock);
}

void ClearQueueManager(QueueManager* manager)
{
    if (manager == nullptr)
        return;

    ClearHashMap(&manager->map);

    DeleteCriticalSection(&manager->lock);
}

QueueSendResult EnqueueOutgoingMessage(
    MessageQueue* queue,
    const void* data,
    uint32_t size,
    uint32_t* sequenceNumber)
{
    if (sequenceNumber != nullptr)
        *sequenceNumber = 0;

    if (queue == nullptr ||
        data == nullptr ||
        sequenceNumber == nullptr ||
        size == 0 ||
        size > MAX_MESSAGE_SIZE)
    {
        return QUEUE_SEND_INVALID_MESSAGE;
    }

    EnterCriticalSection(&queue->lock);

    QueueSendResult result = QUEUE_SEND_FAILED;

    if (!queue->processAttached)
    {
        result = QUEUE_SEND_NOT_ATTACHED;
    }
    else if (IsQueueFull(queue, size))
    {
        result = QUEUE_SEND_FULL;
    }
    else if (queue->nextSequenceNumber == UINT32_MAX)
    {
        result = QUEUE_SEND_FAILED;
    }
    else
    {
        uint32_t sequence =
            queue->nextSequenceNumber;

        if (AppendMessage(
            &queue->sentMessages,
            sequence,
            data,
            size))
        {
            queue->nextSequenceNumber++;

            if (queue->nextToSend == nullptr)
            {
                queue->nextToSend =
                    queue->sentMessages.tail;
            }

            *sequenceNumber = sequence;

            result = QUEUE_SEND_SUCCESS;
        }
    }

    LeaveCriticalSection(&queue->lock);

    return result;
}

QueueReceiveResult StoreIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size)
{
    if (queue == nullptr ||
        data == nullptr ||
        size == 0 ||
        size > MAX_MESSAGE_SIZE ||
        sequenceNumber == 0 ||
        sequenceNumber == UINT32_MAX)
    {
        return QUEUE_RECEIVE_INVALID;
    }

    EnterCriticalSection(&queue->lock);

    QueueReceiveResult result =
        QUEUE_RECEIVE_FAILED;

    if (sequenceNumber < queue->nextExpectedSequence)
    {
        queue->lastPeerAckSent = 0;

        result = QUEUE_RECEIVE_DUPLICATE;
    }
    else if (sequenceNumber > queue->nextExpectedSequence)
    {
        result = QUEUE_RECEIVE_OUT_OF_ORDER;
    }
    else
    {
        if (AppendMessage(
            &queue->receivedMessages,
            sequenceNumber,
            data,
            size))
        {
            queue->nextExpectedSequence++;

            result = QUEUE_RECEIVE_SUCCESS;
        }
    }

    LeaveCriticalSection(&queue->lock);

    return result;
}

bool CopyOutgoingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize)
{
    if (queue == nullptr ||
        sequenceNumber == nullptr ||
        buffer == nullptr ||
        messageSize == nullptr)
    {
        return false;
    }

    *sequenceNumber = 0;
    *messageSize = 0;

    EnterCriticalSection(&queue->lock);

    Message* message = queue->nextToSend;

    bool success = false;

    if (message != nullptr &&
        message->size <= bufferCapacity &&
        message->sequenceNumber >
        queue->lastAcknowledgedSequence &&
        message->sequenceNumber -
        queue->lastAcknowledgedSequence
        <= PROTOCOL_WINDOW_SIZE)
    {
        memcpy(
            buffer,
            message->data,
            message->size
        );

        *sequenceNumber = message->sequenceNumber;
        *messageSize = message->size;

        success = true;
    }

    LeaveCriticalSection(&queue->lock);

    return success;
}

bool AdvanceOutgoingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber)
{
    if (queue == nullptr)
        return false;

    EnterCriticalSection(&queue->lock);

    bool success = false;

    if (queue->nextToSend != nullptr &&
        queue->nextToSend->sequenceNumber ==
        sequenceNumber)
    {
        if (sequenceNumber >
            queue->highestSentSequence)
        {
            queue->highestSentSequence =
                sequenceNumber;
        }

        queue->nextToSend =
            queue->nextToSend->next;

        success = true;
    }

    LeaveCriticalSection(&queue->lock);

    return success;
}

size_t CollectQueues(
    QueueManager* manager,
    MessageQueue** queues,
    size_t capacity)
{
    if (manager == nullptr)
        return 0;

    EnterCriticalSection(&manager->lock);

    size_t count = 0;

    for (size_t i = 0;
        i < HASH_BUCKET_COUNT; i++)
    {
        QueueNode* node =
            manager->map.buckets[i];

        while (node != nullptr)
        {
            if (queues != nullptr &&
                count < capacity)
            {
                queues[count] = &node->queue;
            }

            count++;

            node = node->next;
        }
    }

    LeaveCriticalSection(&manager->lock);

    return count;
}

bool CopyIncomingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize)
{
    if (queue == nullptr ||
        sequenceNumber == nullptr ||
        buffer == nullptr ||
        messageSize == nullptr)
    {
        return false;
    }

    *sequenceNumber = 0;
    *messageSize = 0;

    EnterCriticalSection(&queue->lock);

    Message* message =
        queue->receivedMessages.head;

    bool success = false;

    if (queue->processAttached &&
        message != nullptr &&
        message->size <= bufferCapacity)
    {
        memcpy(
            buffer,
            message->data,
            message->size
        );

        *sequenceNumber = message->sequenceNumber;
        *messageSize = message->size;

        success = true;
    }

    LeaveCriticalSection(&queue->lock);

    return success;
}

bool AcknowledgeIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber)
{
    if (queue == nullptr ||
        sequenceNumber == 0)
    {
        return false;
    }

    EnterCriticalSection(&queue->lock);

    bool success = false;

    Message* message =
        queue->receivedMessages.head;

    if (queue->processAttached &&
        message != nullptr &&
        message->sequenceNumber == sequenceNumber)
    {
        success = RemoveFirst(
            &queue->receivedMessages
        );

        if (success)
        {
            queue->lastProcessAcknowledgedSequence =
                sequenceNumber;
        }
    }

    LeaveCriticalSection(&queue->lock);

    return success;
}

bool AcknowledgeOutgoingMessages(
    MessageQueue* queue,
    uint32_t sequenceNumber)
{
    if (queue == nullptr ||
        sequenceNumber == 0)
    {
        return false;
    }

    EnterCriticalSection(&queue->lock);

    bool success = false;

    if (sequenceNumber <=
        queue->lastAcknowledgedSequence)
    {
        success = true;
    }
    else if (sequenceNumber <=
        queue->highestSentSequence)
    {
        while (queue->nextToSend != nullptr &&
            queue->nextToSend->sequenceNumber
            <= sequenceNumber)
        {
            queue->nextToSend =
                queue->nextToSend->next;
        }

        RemoveAcknowledged(
            &queue->sentMessages,
            sequenceNumber
        );

        queue->lastAcknowledgedSequence =
            sequenceNumber;

        success = true;
    }

    LeaveCriticalSection(&queue->lock);

    return success;
}

uint32_t GetLastReceivedSequence(
    MessageQueue* queue)
{
    if (queue == nullptr)
        return 0;

    EnterCriticalSection(&queue->lock);

    uint32_t sequence =
        queue->nextExpectedSequence - 1;

    LeaveCriticalSection(&queue->lock);

    return sequence;
}

MessageQueue* GetExistingQueue(
    QueueManager* manager,
    const char* queueName)
{
    if (manager == nullptr ||
        !IsValidQueueName(queueName))
    {
        return nullptr;
    }

    EnterCriticalSection(&manager->lock);

    MessageQueue* queue =
        FindQueue(&manager->map, queueName);

    LeaveCriticalSection(&manager->lock);

    return queue;
}

void ResetOutgoingMessages(
    QueueManager* manager)
{
    if (manager == nullptr)
        return;

    EnterCriticalSection(&manager->lock);

    for (size_t i = 0;
        i < HASH_BUCKET_COUNT; i++)
    {
        QueueNode* node =
            manager->map.buckets[i];

        while (node != nullptr)
        {
            MessageQueue* queue = &node->queue;

            EnterCriticalSection(&queue->lock);

            queue->nextToSend =
                queue->sentMessages.head;

            queue->lastPeerAckSent = 0;

            LeaveCriticalSection(&queue->lock);

            node = node->next;
        }
    }

    LeaveCriticalSection(&manager->lock);
}

uint32_t GetPendingPeerAck(
    MessageQueue* queue)
{
    if (queue == nullptr)
        return 0;

    EnterCriticalSection(&queue->lock);

    uint32_t sequence =
        queue->lastProcessAcknowledgedSequence >
        queue->lastPeerAckSent
        ? queue->lastProcessAcknowledgedSequence
        : 0;

    LeaveCriticalSection(&queue->lock);

    return sequence;
}

void MarkPeerAckSent(
    MessageQueue* queue,
    uint32_t sequence)
{
    if (queue == nullptr)
        return;

    EnterCriticalSection(&queue->lock);

    if (sequence <=
        queue->lastProcessAcknowledgedSequence &&
        sequence > queue->lastPeerAckSent)
    {
        queue->lastPeerAckSent = sequence;
    }

    LeaveCriticalSection(&queue->lock);
}

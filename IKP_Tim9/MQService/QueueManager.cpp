#include "QueueManager.h"

bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit)
{
    if (manager == nullptr || memoryLimit == 0)
        return false;

    InitHashMap(&manager->map);

    manager->memoryLimit = memoryLimit;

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
    }

    LeaveCriticalSection(&manager->lock);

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
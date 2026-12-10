#pragma once

#include "MessageQueue.h"

constexpr size_t HASH_BUCKET_COUNT = 257;

struct QueueNode
{
    MessageQueue queue;
    QueueNode* next;
};

struct QueueHashMap
{
    QueueNode* buckets[HASH_BUCKET_COUNT];

    size_t count;
};

void InitHashMap(QueueHashMap* map);

size_t HashQueueName(const char* name);

MessageQueue* FindQueue(
    QueueHashMap* map,
    const char* name
);

MessageQueue* InsertQueue(
    QueueHashMap* map,
    const char* name,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

bool RemoveQueue(
    QueueHashMap* map,
    const char* name
);

void ClearHashMap(QueueHashMap* map);
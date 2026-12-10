#include "QueueHashMap.h"
#include <stdlib.h>
#include <string.h>

// Inicijalizacija prazne hash mape
void InitHashMap(QueueHashMap* map)
{
    if (map == nullptr)
        return;

    for (size_t i = 0; i < HASH_BUCKET_COUNT; i++)
    {
        map->buckets[i] = nullptr;
    }

    map->count = 0;
}

// Izracunavanje indeksa na osnovu naziva
size_t HashQueueName(const char* name)
{
    if (!IsValidQueueName(name))
        return 0;

    uint32_t hash = 5381;

    while (*name != '\0')
    {
        hash = hash * 33 +
            static_cast<unsigned char>(*name);

        name++;
    }

    return hash % HASH_BUCKET_COUNT;
}

// Pronalazenje reda po nazivu
MessageQueue* FindQueue(
    QueueHashMap* map,
    const char* name
)
{
    if (map == nullptr || !IsValidQueueName(name))
        return nullptr;

    size_t index = HashQueueName(name);

    QueueNode* current = map->buckets[index];

    while (current != nullptr)
    {
        if (strcmp(current->queue.name, name) == 0)
        {
            return &current->queue;
        }

        current = current->next;
    }

    return nullptr;
}

// Dodavanje novog reda u mapu
MessageQueue* InsertQueue(
    QueueHashMap* map,
    const char* name,
    size_t memoryLimit
)
{
    if (map == nullptr ||
        !IsValidQueueName(name) ||
        memoryLimit == 0)
    {
        return nullptr;
    }

    // Ako red vec postoji, vracamo postojeci
    MessageQueue* existing = FindQueue(map, name);

    if (existing != nullptr)
        return existing;

    QueueNode* node =
        static_cast<QueueNode*>(
            malloc(sizeof(QueueNode))
            );

    if (node == nullptr)
        return nullptr;

    if (!InitQueue(&node->queue, name, memoryLimit))
    {
        free(node);
        return nullptr;
    }

    size_t index = HashQueueName(name);

    // Umetanje na pocetak lanca
    node->next = map->buckets[index];

    map->buckets[index] = node;

    map->count++;

    return &node->queue;
}

// Brisanje reda po nazivu
bool RemoveQueue(
    QueueHashMap* map,
    const char* name
)
{
    if (map == nullptr || !IsValidQueueName(name))
        return false;

    size_t index = HashQueueName(name);

    QueueNode* current = map->buckets[index];
    QueueNode* previous = nullptr;

    while (current != nullptr)
    {
        if (strcmp(current->queue.name, name) == 0)
        {
            // Ne brisemo aktivan red ili red sa porukama
            if (current->queue.processAttached ||
                !IsEmpty(&current->queue.sentMessages) ||
                !IsEmpty(&current->queue.receivedMessages))
            {
                return false;
            }

            if (previous == nullptr)
            {
                map->buckets[index] = current->next;
            }
            else
            {
                previous->next = current->next;
            }

            ClearQueue(&current->queue);

            free(current);

            map->count--;

            return true;
        }

        previous = current;
        current = current->next;
    }

    return false;
}

// Oslobadjanje kompletne hash mape
void ClearHashMap(QueueHashMap* map)
{
    if (map == nullptr)
        return;

    for (size_t i = 0; i < HASH_BUCKET_COUNT; i++)
    {
        QueueNode* current = map->buckets[i];

        while (current != nullptr)
        {
            QueueNode* next = current->next;

            ClearQueue(&current->queue);

            free(current);

            current = next;
        }

        map->buckets[i] = nullptr;
    }

    map->count = 0;
}
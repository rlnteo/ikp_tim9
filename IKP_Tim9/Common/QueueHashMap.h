#pragma once

#include "MessageQueue.h"

constexpr size_t HASH_BUCKET_COUNT = 257;

// Element lanca za rjesavanje hash kolizija.
struct QueueNode
{
    MessageQueue queue;
    QueueNode* next;
};

// Hash mapa redova indeksiranih nazivom.
struct QueueHashMap
{
    QueueNode* buckets[HASH_BUCKET_COUNT];

    size_t count;
};

// Inicijalizuje praznu hash mapu.
void InitHashMap(QueueHashMap* map);

// Izracunava indeks bucketa na osnovu naziva.
size_t HashQueueName(const char* name);

// Pronalazi red po nazivu.
// Vraca nullptr ako red ne postoji.
MessageQueue* FindQueue(
    QueueHashMap* map,
    const char* name
);

// Kreira novi red ili vraca postojeci.
// memoryLimit predstavlja ogranicenje odlaznih poruka.
MessageQueue* InsertQueue(
    QueueHashMap* map,
    const char* name,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

// Uklanja prazan red bez povezanog procesa.
// Vraca true ako je uklanjanje uspjesno.
bool RemoveQueue(
    QueueHashMap* map,
    const char* name
);

// Oslobadja sve redove i elemente hash mape.
void ClearHashMap(QueueHashMap* map);
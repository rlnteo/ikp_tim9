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

// Imenovani red sa dolaznim i odlaznim porukama.
struct MessageQueue
{
    char name[QUEUE_NAME_SIZE];

    MessageList sentMessages;
    MessageList receivedMessages;

    // Redni brojevi za FIFO, ACK i deduplikaciju.
    uint32_t nextSequenceNumber;
    uint32_t nextExpectedSequence;
    uint32_t lastAcknowledgedSequence;
    uint32_t highestSentSequence;
    uint32_t lastProcessAcknowledgedSequence;
    uint32_t lastPeerAckSent;

    // Pokazivac na sljedecu poruku za slanje.
    Message* nextToSend;

    size_t memoryLimit;

    bool processAttached;

    // Zastita reda od konkurentnog pristupa.
    CRITICAL_SECTION lock;
};

// Provjerava ispravnost naziva reda.
bool IsValidQueueName(const char* name);

// Inicijalizuje red, liste i memorijsko ogranicenje.
// Vraca true ako je inicijalizacija uspjesna.
bool InitQueue(
    MessageQueue* queue,
    const char* name,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

// Provjerava da li bi nova odlazna poruka
// velicine size prekoracila memorijsko ogranicenje.
bool IsQueueFull(
    const MessageQueue* queue,
    uint32_t size
);

// Oslobadja poruke i kriticnu sekciju reda.
void ClearQueue(MessageQueue* queue);
#pragma once

#include "Message.h"
#include <stddef.h>

// Jednostruko ulancana FIFO lista poruka.
struct MessageList
{
    Message* head;
    Message* tail;
    size_t count;
    size_t totalBytes;
};

// Inicijalizuje praznu listu.
void InitList(MessageList* list);

// Dodaje kopiju poruke na kraj liste.
// Vraca true ako je dodavanje uspjesno.
bool AppendMessage(
    MessageList* list,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size
);

// Vraca prvu poruku bez uklanjanja iz liste.
Message* PeekMessage(MessageList* list);

// Uklanja prvu poruku i oslobadja njenu memoriju.
// Vraca true ako je poruka uklonjena.
bool RemoveFirst(MessageList* list);

// Uklanja poruke do potvrdjenog rednog broja.
// Vraca broj uklonjenih poruka.
size_t RemoveAcknowledged(
    MessageList* list,
    uint32_t acknowledgedNumber
);

// Provjerava da li je lista prazna.
bool IsEmpty(const MessageList* list);

// Oslobadja sve poruke iz liste.
void ClearList(MessageList* list);
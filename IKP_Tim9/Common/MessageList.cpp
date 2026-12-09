#include "MessageList.h"
#include <stdlib.h>
#include <string.h>

// Inicijalizacija prazne liste
void InitList(MessageList* list)
{
    list->head = nullptr;
    list->tail = nullptr;
    list->count = 0;
    list->totalBytes = 0;
}

// Dodavanje poruke na kraj liste
bool AppendMessage(
    MessageList* list,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size)
{
    if (list == nullptr || data == nullptr || size == 0)
        return false;

    if (size > SIZE_MAX - list->totalBytes)
        return false;

    Message* message =
        (Message*)malloc(sizeof(Message));

    if (message == nullptr)
        return false;

    message->data = (char*)malloc(size);

    if (message->data == nullptr)
    {
        free(message);
        return false;
    }

    memcpy(message->data, data, size);

    message->sequenceNumber = sequenceNumber;
    message->size = size;
    message->next = nullptr;

    if (list->head == nullptr)
    {
        list->head = message;
        list->tail = message;
    }
    else
    {
        list->tail->next = message;
        list->tail = message;
    }

    list->count++;
    list->totalBytes += size;

    return true;
}

// Pristup prvoj poruci bez uklanjanja
Message* PeekMessage(MessageList* list)
{
    return list->head;
}

// Uklanjanje prve poruke
bool RemoveFirst(MessageList* list)
{
    if (list->head == nullptr)
        return false;

    Message* oldHead = list->head;

    list->head = oldHead->next;

    if (list->head == nullptr)
        list->tail = nullptr;

    list->count--;
    list->totalBytes -= oldHead->size;

    free(oldHead->data);
    free(oldHead);

    return true;
}

// Kumulativno brisanje potvrdjenih poruka
size_t RemoveAcknowledged(
    MessageList* list,
    uint32_t acknowledgedNumber)
{
    size_t removed = 0;

    while (list->head != nullptr &&
        list->head->sequenceNumber <= acknowledgedNumber)
    {
        RemoveFirst(list);
        removed++;
    }

    return removed;
}

// Provjera da li je lista prazna
bool IsEmpty(const MessageList* list)
{
    return list->head == nullptr;
}

// Oslobadjanje kompletne liste
void ClearList(MessageList* list)
{
    while (!IsEmpty(list))
    {
        RemoveFirst(list);
    }
}
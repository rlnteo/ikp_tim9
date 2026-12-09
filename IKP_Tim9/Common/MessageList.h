#pragma once

#include "Message.h"
#include <stddef.h>

struct MessageList
{
    Message* head;
    Message* tail;
    size_t count;
    size_t totalBytes;
};

void InitList(MessageList* list);

bool AppendMessage(
    MessageList* list,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size
);

Message* PeekMessage(MessageList* list);

bool RemoveFirst(MessageList* list);

size_t RemoveAcknowledged(
    MessageList* list,
    uint32_t acknowledgedNumber
);

bool IsEmpty(const MessageList* list);

void ClearList(MessageList* list);

#include "PeerSender.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static bool SendUpdatedQueueList(
    PeerContext* context,
    MessageQueue** queues,
    size_t count)
{
    for (size_t i = 0; i < count; i++)
    {
        ProtocolHeader header = {};

        header.type = MSG_QUEUE_LIST;
        header.payloadSize = QUEUE_NAME_SIZE;

        if (!SendPeerPacket(
            context,
            &header,
            queues[i]->name))
        {
            return false;
        }
    }

    ProtocolHeader endHeader = {};

    endHeader.type = MSG_QUEUE_LIST;

    if (!SendPeerPacket(
        context,
        &endHeader,
        nullptr))
    {
        return false;
    }

    printf(
        "Updated queue list sent. Total queues: %zu\n",
        count
    );

    return true;
}

DWORD WINAPI PeerSenderThread(
    LPVOID parameter)
{
    PeerContext* context =
        (PeerContext*)parameter;

    if (context == nullptr ||
        context->manager == nullptr ||
        context->socket == INVALID_SOCKET ||
        context->sendEvent == nullptr)
    {
        return 1;
    }

    char* buffer = (char*)malloc(
        PROTOCOL_MAX_PAYLOAD
    );

    if (buffer == nullptr)
    {
        InterlockedExchange(
            &context->running, 0);

        SetEvent(context->sendEvent);

        shutdown(context->socket, SD_BOTH);

        return 1;
    }

    size_t lastAnnouncedCount = 0;

    while (InterlockedCompareExchange(
        &context->running, 0, 0) != 0)
    {
        size_t capacity = CollectQueues(
            context->manager,
            nullptr,
            0
        );

        bool sentSomething = false;

        if (capacity > 0)
        {
            MessageQueue** queues =
                (MessageQueue**)calloc(
                    capacity,
                    sizeof(MessageQueue*)
                );

            if (queues == nullptr)
                break;

            size_t count = CollectQueues(
                context->manager,
                queues,
                capacity
            );

            if (count > capacity)
                count = capacity;

            // Sinhronizacija novih redova

            if (count != lastAnnouncedCount)
            {
                if (!SendUpdatedQueueList(
                    context,
                    queues,
                    count))
                {
                    free(queues);
                    break;
                }

                lastAnnouncedCount = count;
                sentSomething = true;
            }

            for (size_t i = 0; i < count; i++)
            {
                if (InterlockedCompareExchange(
                    &context->running, 0, 0) == 0)
                {
                    break;
                }

                MessageQueue* queue = queues[i];

                if (queue == nullptr)
                    continue;

                // Slanje kumulativnog ACK-a

                uint32_t ackSequence =
                    GetPendingPeerAck(queue);

                if (ackSequence != 0)
                {
                    ProtocolHeader ack = {};

                    ack.type = MSG_ACK;
                    ack.sequenceNumber = ackSequence;

                    strcpy_s(
                        ack.queueName,
                        queue->name
                    );

                    if (!SendPeerPacket(
                        context,
                        &ack,
                        nullptr))
                    {
                        InterlockedExchange(
                            &context->running, 0);

                        break;
                    }

                    MarkPeerAckSent(
                        queue,
                        ackSequence
                    );

                    sentSomething = true;

                    printf(
                        "Peer ACK sent: queue=%s, seq=%u\n",
                        ack.queueName,
                        ackSequence
                    );
                }

                // Slanje DATA paketa

                uint32_t sequence = 0;
                uint32_t size = 0;

                if (!CopyOutgoingMessage(
                    queue,
                    &sequence,
                    buffer,
                    PROTOCOL_MAX_PAYLOAD,
                    &size))
                {
                    continue;
                }

                ProtocolHeader header = {};

                header.type = MSG_DATA;
                header.sequenceNumber = sequence;
                header.payloadSize = size;

                strcpy_s(
                    header.queueName,
                    queue->name
                );

                if (!AdvanceOutgoingMessage(
                    queue,
                    sequence))
                {
                    continue;
                }

                bool sent = SendPeerPacket(
                    context,
                    &header,
                    buffer
                );

                if (!sent)
                {
                    InterlockedExchange(
                        &context->running, 0);

                    break;
                }

                sentSomething = true;

                printf(
                    "Peer DATA sent: queue=%s, seq=%u\n",
                    header.queueName,
                    sequence
                );
            }

            free(queues);
        }

        if (!sentSomething &&
            InterlockedCompareExchange(
                &context->running, 0, 0) != 0)
        {
            if (WaitForSingleObject(
                context->sendEvent,
                INFINITE) != WAIT_OBJECT_0)
            {
                break;
            }
        }
    }

    InterlockedExchange(
        &context->running, 0);

    SetEvent(context->sendEvent);

    shutdown(context->socket, SD_BOTH);

    free(buffer);

    return 0;
}
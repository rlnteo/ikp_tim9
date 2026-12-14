
#include "PeerSender.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

            for (size_t i = 0;
                i < count && i < capacity;
                i++)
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

                // Evidentiranje pokusaja slanja
                // prije upisa na TCP soket.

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
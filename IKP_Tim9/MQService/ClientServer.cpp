
#include "ClientServer.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct ClientContext
{
    SOCKET socket;
    QueueManager* manager;
    HANDLE thread;
    HANDLE stopEvent;
    ClientContext* next;
};

static bool ReceiveClientBytes(
    ClientContext* context,
    void* buffer,
    int length)
{
    char* data = (char*)buffer;
    int totalReceived = 0;

    while (totalReceived < length)
    {
        if (WaitForSingleObject(
            context->stopEvent,
            0) != WAIT_TIMEOUT)
        {
            return false;
        }

        int received = recv(
            context->socket,
            data + totalReceived,
            length - totalReceived,
            0
        );

        if (received == 0)
            return false;

        if (received == SOCKET_ERROR)
        {
            int error = WSAGetLastError();

            if (error == WSAETIMEDOUT ||
                error == WSAEWOULDBLOCK)
            {
                continue;
            }

            return false;
        }

        totalReceived += received;
    }

    return true;
}

static bool ReceiveClientHeader(
    ClientContext* context,
    ProtocolHeader* header)
{
    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    if (!ReceiveClientBytes(
        context,
        buffer,
        (int)PROTOCOL_HEADER_SIZE))
    {
        return false;
    }

    return DeserializeHeader(buffer, header);
}

static bool ReceiveClientPayload(
    ClientContext* context,
    const ProtocolHeader* header,
    void* buffer,
    size_t capacity)
{
    if (!ValidateHeader(header))
        return false;

    if (header->payloadSize == 0)
        return true;

    if (buffer == nullptr ||
        capacity < header->payloadSize)
    {
        return false;
    }

    return ReceiveClientBytes(
        context,
        buffer,
        (int)header->payloadSize
    );
}


static DWORD WINAPI ClientThread(LPVOID parameter)
{
    ClientContext* context =
        (ClientContext*)parameter;

    SOCKET client = context->socket;
    QueueManager* manager = context->manager;

    MessageQueue* attachedQueue = nullptr;

    ProtocolHeader request = {};

    if (ReceiveClientHeader(context, &request) &&
        request.type == MSG_ATTACH &&
        request.payloadSize == 0 &&
        request.sequenceNumber == 0)
    {
        AttachResult result = AttachProcess(
            manager,
            request.queueName,
            &attachedQueue
        );

        ProtocolHeader response = {};

        response.type =
            result == ATTACH_SUCCESS
            ? MSG_ATTACH_OK
            : MSG_ATTACH_ERROR;

        response.sequenceNumber = 0;
        response.payloadSize = 0;

        strcpy_s(
            response.queueName,
            request.queueName
        );

        bool sent = SendPacket(
            client,
            &response,
            nullptr
        );

        if (sent && result == ATTACH_SUCCESS)
        {
            printf(
                "Process attached to queue: %s\n",
                attachedQueue->name
            );

            while (true)
            {
                ProtocolHeader nextRequest = {};

                if (!ReceiveClientHeader(
                    context,
                    &nextRequest))
                {
                    break;
                }

                if (strcmp(
                    nextRequest.queueName,
                    attachedQueue->name) != 0)
                {
                    break;
                }

                // Odvajanje procesa od reda.

                if (nextRequest.type == MSG_DETACH)
                    break;

                // Zahtjev za prijem poruke.

                if (nextRequest.type == MSG_RECEIVE)
                {
                    if (nextRequest.payloadSize != 0 ||
                        nextRequest.sequenceNumber != 0)
                    {
                        break;
                    }

                    char* buffer = (char*)malloc(
                        PROTOCOL_MAX_PAYLOAD
                    );

                    if (buffer == nullptr)
                        break;

                    uint32_t sequence = 0;
                    uint32_t size = 0;

                    bool found = CopyIncomingMessage(
                        attachedQueue,
                        &sequence,
                        buffer,
                        PROTOCOL_MAX_PAYLOAD,
                        &size
                    );

                    ProtocolHeader response = {};

                    response.type = found
                        ? MSG_DELIVER
                        : MSG_RECEIVE_EMPTY;

                    response.sequenceNumber = sequence;
                    response.payloadSize = size;

                    strcpy_s(
                        response.queueName,
                        attachedQueue->name
                    );

                    bool sent = SendPacket(
                        client,
                        &response,
                        found ? buffer : nullptr
                    );

                    free(buffer);

                    if (!sent)
                        break;

                    continue;
                }

                // Potvrda prijema lokalnog procesa.

                if (nextRequest.type == MSG_PROCESS_ACK)
                {
                    if (nextRequest.payloadSize != 0 ||
                        nextRequest.sequenceNumber == 0)
                    {
                        break;
                    }

                    bool acknowledged =
                        AcknowledgeIncomingMessage(
                            attachedQueue,
                            nextRequest.sequenceNumber
                        );

                    ProtocolHeader response = {};

                    response.type = acknowledged
                        ? MSG_PROCESS_ACK_OK
                        : MSG_PROCESS_ACK_ERROR;

                    response.sequenceNumber =
                        nextRequest.sequenceNumber;

                    response.payloadSize = 0;

                    strcpy_s(
                        response.queueName,
                        attachedQueue->name
                    );

                    if (acknowledged)
                    {
                        if (manager->sendEvent != nullptr)
                        {
                            SetEvent(manager->sendEvent);
                        }

                        printf(
                            "Process ACK: queue=%s, seq=%u\n",
                            attachedQueue->name,
                            nextRequest.sequenceNumber
                        );
                    }

                    if (!SendPacket(
                        client,
                        &response,
                        nullptr))
                    {
                        break;
                    }

                    continue;
                }

                // Zahtjev za slanje poruke.

                if (nextRequest.type != MSG_SEND ||
                    nextRequest.sequenceNumber != 0 ||
                    nextRequest.payloadSize == 0)
                {
                    break;
                }

                char* payload = (char*)malloc(
                    nextRequest.payloadSize
                );

                if (payload == nullptr)
                    break;

                if (!ReceiveClientPayload(
                    context,
                    &nextRequest,
                    payload,
                    nextRequest.payloadSize))
                {
                    free(payload);
                    break;
                }

                uint32_t sequence = 0;

                QueueSendResult sendResult =
                    EnqueueOutgoingMessage(
                        attachedQueue,
                        payload,
                        nextRequest.payloadSize,
                        &sequence
                    );

                free(payload);

                ProtocolHeader sendResponse = {};

                sendResponse.type =
                    sendResult == QUEUE_SEND_SUCCESS
                    ? MSG_SEND_OK
                    : MSG_SEND_ERROR;

                sendResponse.sequenceNumber = sequence;
                sendResponse.payloadSize = 0;

                strcpy_s(
                    sendResponse.queueName,
                    attachedQueue->name
                );

                if (sendResult == QUEUE_SEND_SUCCESS)
                {
                    if (manager->sendEvent != nullptr)
                    {
                        SetEvent(manager->sendEvent);
                    }

                    printf(
                        "Message stored: queue=%s, seq=%u, size=%u\n",
                        attachedQueue->name,
                        sequence,
                        nextRequest.payloadSize
                    );
                }
                else
                {
                    printf(
                        "Message rejected: queue=%s, error=%d\n",
                        attachedQueue->name,
                        (int)sendResult
                    );
                }

                if (!SendPacket(
                    client,
                    &sendResponse,
                    nullptr))
                {
                    break;
                }
            }
        }
    }

    if (attachedQueue != nullptr)
    {
        printf(
            "Process detached from queue: %s\n",
            attachedQueue->name
        );

        DetachProcess(attachedQueue);
    }

    shutdown(client, SD_BOTH);

    // Soket i kontekst oslobadja glavna
    // nit lokalnog servera.

    return 0;
}

// Oslobadjanje zavrsenih klijentskih niti.

static void CleanupFinishedClients(
    ClientContext** head)
{
    ClientContext** current = head;

    while (*current != nullptr)
    {
        ClientContext* context = *current;

        if (WaitForSingleObject(
            context->thread,
            0) == WAIT_OBJECT_0)
        {
            *current = context->next;

            closesocket(context->socket);

            CloseHandle(context->thread);

            free(context);
        }
        else
        {
            current = &context->next;
        }
    }
}

// Zaustavljanje svih aktivnih klijenata.

static void StopAllClients(
    ClientContext** head)
{
    printf("Stopping local clients...\n");

    ClientContext* current = *head;

    // Prvo prekidamo komunikaciju svih klijenata.

    while (current != nullptr)
    {
        shutdown(
            current->socket,
            SD_BOTH
        );

        current = current->next;
    }

    // Zatim cekamo zavrsetak svih niti.

    while (*head != nullptr)
    {
        ClientContext* context = *head;

        WaitForSingleObject(
            context->thread,
            INFINITE
        );

        closesocket(context->socket);

        CloseHandle(context->thread);

        *head = context->next;

        free(context);
    }

    printf("All local client threads stopped.\n");
}

SOCKET CreateListeningSocket()
{
    SOCKET listenSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(SERVER_PORT);

    address.sin_addr.s_addr =
        htonl(INADDR_LOOPBACK);

    if (bind(
        listenSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listenSocket);

        return INVALID_SOCKET;
    }

    if (listen(
        listenSocket,
        SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listenSocket);

        return INVALID_SOCKET;
    }

    return listenSocket;
}

void RunClientServer(
    SOCKET listenSocket,
    QueueManager* manager,
    HANDLE stopEvent)
{
    if (listenSocket == INVALID_SOCKET ||
        manager == nullptr ||
        stopEvent == nullptr)
    {
        return;
    }

    ClientContext* clients = nullptr;

    printf(
        "MQService listening on port %hu\n",
        SERVER_PORT
    );

    while (WaitForSingleObject(
        stopEvent,
        0) == WAIT_TIMEOUT)
    {
        CleanupFinishedClients(&clients);

        fd_set readSet;

        FD_ZERO(&readSet);
        FD_SET(listenSocket, &readSet);

        timeval timeout = {};

        timeout.tv_sec = 0;
        timeout.tv_usec = 200000;

        int ready = select(
            0,
            &readSet,
            nullptr,
            nullptr,
            &timeout
        );

        if (ready == SOCKET_ERROR)
            break;

        if (ready == 0)
            continue;

        if (WaitForSingleObject(
            stopEvent,
            0) != WAIT_TIMEOUT)
        {
            break;
        }

        SOCKET client = accept(
            listenSocket,
            nullptr,
            nullptr
        );

        if (client == INVALID_SOCKET)
            break;

        ClientContext* context =
            (ClientContext*)calloc(
                1,
                sizeof(ClientContext)
            );

        if (context == nullptr)
        {
            closesocket(client);
            continue;
        }


        context->socket = client;
        context->manager = manager;
        context->stopEvent = stopEvent;

        DWORD timeoutMs = 200;

        if (setsockopt(
            client,
            SOL_SOCKET,
            SO_RCVTIMEO,
            (const char*)&timeoutMs,
            sizeof(timeoutMs)) == SOCKET_ERROR)
        {
            closesocket(client);
            free(context);
            continue;
        }

        // Ogranicenje blokirajuceg slanja.

        DWORD sendTimeoutMs = 1000;

        if (setsockopt(
            client,
            SOL_SOCKET,
            SO_SNDTIMEO,
            (const char*)&sendTimeoutMs,
            sizeof(sendTimeoutMs)) == SOCKET_ERROR)
        {
            closesocket(client);
            free(context);
            continue;
        }


        context->thread = CreateThread(
            nullptr,
            0,
            ClientThread,
            context,
            0,
            nullptr
        );

        if (context->thread == nullptr)
        {
            closesocket(client);
            free(context);

            continue;
        }

        context->next = clients;

        clients = context;
    }

    printf("Local server stopping...\n");

    StopAllClients(&clients);

    printf("Local server stopped.\n");
}

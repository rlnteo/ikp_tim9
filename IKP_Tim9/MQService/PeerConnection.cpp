
#include "PeerConnection.h"
#include "PeerSender.h"
#include "PeerReciever.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static bool StopRequested(HANDLE stopEvent)
{
    return WaitForSingleObject(
        stopEvent, 0
    ) != WAIT_TIMEOUT;
}

struct PeerStopContext
{
    SOCKET socket;
    HANDLE stopEvent;
    HANDLE finishedEvent;
};

static DWORD WINAPI PeerStopThread(
    LPVOID parameter)
{
    PeerStopContext* context =
        (PeerStopContext*)parameter;

    HANDLE events[2] = {
        context->stopEvent,
        context->finishedEvent
    };

    DWORD result = WaitForMultipleObjects(
        2,
        events,
        FALSE,
        INFINITE
    );

    if (result == WAIT_OBJECT_0)
    {
        shutdown(context->socket, SD_BOTH);
    }

    return 0;
}

static bool SendQueueList(
    SOCKET socket,
    QueueManager* manager)
{
    size_t capacity =
        CollectQueues(manager, nullptr, 0);

    MessageQueue** queues = nullptr;

    if (capacity > 0)
    {
        queues = (MessageQueue**)calloc(
            capacity,
            sizeof(MessageQueue*)
        );

        if (queues == nullptr)
            return false;
    }

    size_t count = CollectQueues(
        manager,
        queues,
        capacity
    );

    if (count > capacity)
        count = capacity;

    ProtocolHeader hello = {};

    hello.type = MSG_HELLO;

    if (!SendPacket(socket, &hello, nullptr))
    {
        free(queues);
        return false;
    }

    for (size_t i = 0; i < count; i++)
    {
        ProtocolHeader header = {};

        header.type = MSG_QUEUE_LIST;
        header.payloadSize = QUEUE_NAME_SIZE;

        if (!SendPacket(
            socket,
            &header,
            queues[i]->name))
        {
            free(queues);
            return false;
        }
    }

    free(queues);

    ProtocolHeader end = {};

    end.type = MSG_QUEUE_LIST;

    return SendPacket(socket, &end, nullptr);
}

static bool ReceiveQueueList(
    SOCKET socket,
    QueueManager* manager)
{
    ProtocolHeader hello = {};

    if (!ReceiveHeader(socket, &hello) ||
        hello.type != MSG_HELLO ||
        hello.payloadSize != 0 ||
        hello.sequenceNumber != 0)
    {
        return false;
    }

    while (true)
    {
        ProtocolHeader header = {};

        if (!ReceiveHeader(socket, &header))
            return false;

        if (header.type != MSG_QUEUE_LIST ||
            header.sequenceNumber != 0)
        {
            return false;
        }

        if (header.payloadSize == 0)
            return true;

        if (header.payloadSize != QUEUE_NAME_SIZE)
            return false;

        char queueName[QUEUE_NAME_SIZE] = {};

        if (!ReceivePayload(
            socket,
            &header,
            queueName,
            sizeof(queueName)))
        {
            return false;
        }

        if (!IsValidQueueName(queueName))
            return false;

        MessageQueue* queue =
            GetOrCreateQueue(
                manager,
                queueName
            );

        if (queue == nullptr)
            return false;

        printf(
            "Peer queue synchronized: %s\n",
            queueName
        );
    }
}

static bool ExchangeQueueLists(
    SOCKET socket,
    QueueManager* manager,
    int mode)
{
    printf("Synchronizing queue lists...\n");

    bool success = false;

    if (mode == 1)
    {
        success =
            ReceiveQueueList(socket, manager) &&
            SendQueueList(socket, manager);
    }
    else if (mode == 2)
    {
        success =
            SendQueueList(socket, manager) &&
            ReceiveQueueList(socket, manager);
    }

    if (success)
    {
        printf(
            "Queue synchronization completed. "
            "Total queues: %zu\n",
            CollectQueues(manager, nullptr, 0)
        );
    }

    return success;
}

SOCKET CreatePeerListener(unsigned short port)
{
    SOCKET listener = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (listener == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr =
        htonl(INADDR_ANY);

    if (bind(
        listener,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listener);
        return INVALID_SOCKET;
    }

    if (listen(
        listener,
        SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listener);
        return INVALID_SOCKET;
    }

    // Neblokirajuci listener.

    u_long nonBlocking = 1;

    if (ioctlsocket(
        listener,
        FIONBIO,
        &nonBlocking) == SOCKET_ERROR)
    {
        closesocket(listener);
        return INVALID_SOCKET;
    }

    printf(
        "Peer listener started on port %hu\n",
        port
    );

    return listener;
}

SOCKET AcceptPeerConnection(SOCKET listener)
{
    SOCKET peerSocket = accept(
        listener,
        nullptr,
        nullptr
    );

    if (peerSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    // Vracanje prihvacenog soketa
    // u blokirajuci rezim.

    u_long blocking = 0;

    if (ioctlsocket(
        peerSocket,
        FIONBIO,
        &blocking) == SOCKET_ERROR)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    if (!EnableKeepAlive(peerSocket))
    {
        printf("TCP keep-alive failed.\n");

        closesocket(peerSocket);

        return INVALID_SOCKET;
    }

    printf("TCP keep-alive enabled.\n");
    printf("Peer service connected.\n");

    return peerSocket;
}

static SOCKET WaitForPeer(
    SOCKET listener,
    HANDLE stopEvent)
{
    while (!StopRequested(stopEvent))
    {
        fd_set readSet;

        FD_ZERO(&readSet);
        FD_SET(listener, &readSet);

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
            return INVALID_SOCKET;

        if (ready == 0)
            continue;

        if (StopRequested(stopEvent))
            return INVALID_SOCKET;

        return AcceptPeerConnection(listener);
    }

    return INVALID_SOCKET;
}

static SOCKET ConnectToPeerInternal(
    const char* ipAddress,
    unsigned short port,
    HANDLE stopEvent)
{
    if (ipAddress == nullptr)
        return INVALID_SOCKET;

    SOCKET peerSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (peerSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);

    if (inet_pton(
        AF_INET,
        ipAddress,
        &address.sin_addr) != 1)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    u_long nonBlocking = 1;

    if (ioctlsocket(
        peerSocket,
        FIONBIO,
        &nonBlocking) == SOCKET_ERROR)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    int result = connect(
        peerSocket,
        (sockaddr*)&address,
        sizeof(address)
    );

    bool connected = result == 0;

    if (!connected)
    {
        int error = WSAGetLastError();

        if (error != WSAEWOULDBLOCK &&
            error != WSAEINPROGRESS &&
            error != WSAEALREADY)
        {
            closesocket(peerSocket);
            return INVALID_SOCKET;
        }

        ULONGLONG start = GetTickCount64();

        while (GetTickCount64() - start < 5000)
        {
            if (stopEvent != nullptr &&
                StopRequested(stopEvent))
            {
                break;
            }

            fd_set writeSet;
            fd_set errorSet;

            FD_ZERO(&writeSet);
            FD_ZERO(&errorSet);

            FD_SET(peerSocket, &writeSet);
            FD_SET(peerSocket, &errorSet);

            timeval timeout = {};

            timeout.tv_sec = 0;
            timeout.tv_usec = 200000;

            int ready = select(
                0,
                nullptr,
                &writeSet,
                &errorSet,
                &timeout
            );

            if (ready == SOCKET_ERROR)
                break;

            if (ready == 0)
                continue;

            int socketError = 0;
            int length = sizeof(socketError);

            if (getsockopt(
                peerSocket,
                SOL_SOCKET,
                SO_ERROR,
                (char*)&socketError,
                &length) == 0 &&
                socketError == 0 &&
                FD_ISSET(peerSocket, &writeSet))
            {
                connected = true;
            }

            break;
        }
    }

    if (!connected ||
        (stopEvent != nullptr &&
            StopRequested(stopEvent)))
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    // Vracanje u blokirajuci rezim
    // za postojece sendAll i recvAll funkcije.

    u_long blocking = 0;

    if (ioctlsocket(
        peerSocket,
        FIONBIO,
        &blocking) == SOCKET_ERROR)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    if (!EnableKeepAlive(peerSocket))
    {
        printf("TCP keep-alive failed.\n");

        closesocket(peerSocket);

        return INVALID_SOCKET;
    }

    printf("TCP keep-alive enabled.\n");
    printf("Connected to peer service.\n");

    return peerSocket;
}

SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port)
{
    return ConnectToPeerInternal(
        ipAddress,
        port,
        nullptr
    );
}

DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter)
{
    PeerContext* context =
        (PeerContext*)parameter;

    if (context == nullptr)
        return 1;

    HANDLE senderThread = CreateThread(
        nullptr,
        0,
        PeerSenderThread,
        context,
        0,
        nullptr
    );

    HANDLE receiverThread = CreateThread(
        nullptr,
        0,
        PeerReceiverThread,
        context,
        0,
        nullptr
    );

    if (senderThread == nullptr ||
        receiverThread == nullptr)
    {
        InterlockedExchange(
            &context->running, 0
        );

        SetEvent(context->sendEvent);

        shutdown(context->socket, SD_BOTH);
    }

    if (senderThread != nullptr)
    {
        WaitForSingleObject(
            senderThread, INFINITE
        );

        CloseHandle(senderThread);
    }

    if (receiverThread != nullptr)
    {
        WaitForSingleObject(
            receiverThread, INFINITE
        );

        CloseHandle(receiverThread);
    }

    // Soket zatvara PeerReconnectThread
    // nakon zavrsetka PeerStopThread niti.

    printf("Peer communication threads stopped.\n");

    return 0;
}

bool SendPeerPacket(
    PeerContext* context,
    const ProtocolHeader* header,
    const void* payload)
{
    if (context == nullptr ||
        header == nullptr)
    {
        return false;
    }

    EnterCriticalSection(
        &context->socketSendLock
    );

    bool success = false;

    if (InterlockedCompareExchange(
        &context->running, 0, 0) != 0)
    {
        success = SendPacket(
            context->socket,
            header,
            payload
        );
    }

    LeaveCriticalSection(
        &context->socketSendLock
    );

    return success;
}

DWORD WINAPI PeerReconnectThread(
    LPVOID parameter)
{
    PeerReconnectContext* reconnect =
        (PeerReconnectContext*)parameter;

    if (reconnect == nullptr ||
        reconnect->manager == nullptr ||
        reconnect->stopEvent == nullptr)
    {
        return 1;
    }

    SOCKET peerListener = INVALID_SOCKET;

    while (!StopRequested(reconnect->stopEvent) &&
        InterlockedCompareExchange(
            &reconnect->running, 0, 0) != 0)
    {
        SOCKET peerSocket = INVALID_SOCKET;

        if (reconnect->mode == 1)
        {
            if (peerListener == INVALID_SOCKET)
            {
                peerListener =
                    CreatePeerListener(PEER_PORT);
            }

            if (peerListener != INVALID_SOCKET)
            {
                printf(
                    "Waiting for peer service...\n"
                );

                peerSocket = WaitForPeer(
                    peerListener,
                    reconnect->stopEvent
                );

                if (peerSocket == INVALID_SOCKET)
                {
                    closesocket(peerListener);

                    peerListener = INVALID_SOCKET;
                }
            }
        }
        else if (reconnect->mode == 2)
        {
            printf(
                "Connecting to peer service...\n"
            );

            peerSocket = ConnectToPeerInternal(
                reconnect->ipAddress,
                PEER_PORT,
                reconnect->stopEvent
            );
        }
        else
        {
            break;
        }

        if (StopRequested(reconnect->stopEvent))
        {
            if (peerSocket != INVALID_SOCKET)
                closesocket(peerSocket);

            break;
        }

        if (peerSocket == INVALID_SOCKET)
        {
            printf(
                "Connection unavailable. Retrying...\n"
            );

            WaitForSingleObject(
                reconnect->stopEvent,
                PEER_RECONNECT_DELAY
            );

            continue;
        }

        HANDLE finishedEvent = CreateEvent(
            nullptr,
            TRUE,
            FALSE,
            nullptr
        );

        if (finishedEvent == nullptr)
        {
            closesocket(peerSocket);
            break;
        }

        PeerStopContext stopContext = {};

        stopContext.socket = peerSocket;

        stopContext.stopEvent =
            reconnect->stopEvent;

        stopContext.finishedEvent =
            finishedEvent;

        HANDLE stopThread = CreateThread(
            nullptr,
            0,
            PeerStopThread,
            &stopContext,
            0,
            nullptr
        );

        if (stopThread == nullptr)
        {
            CloseHandle(finishedEvent);
            closesocket(peerSocket);

            break;
        }

        // Razmjena redova prije DATA i ACK paketa.

        bool synchronized = ExchangeQueueLists(
            peerSocket,
            reconnect->manager,
            reconnect->mode
        );

        if (synchronized &&
            !StopRequested(reconnect->stopEvent))
        {
            ResetOutgoingMessages(
                reconnect->manager
            );

            PeerContext context = {};

            context.socket = peerSocket;
            context.manager = reconnect->manager;
            context.running = 1;

            context.sendEvent =
                reconnect->manager->sendEvent;

            InitializeCriticalSection(
                &context.socketSendLock
            );

            SetEvent(context.sendEvent);

            printf(
                "Peer communication started.\n"
            );

            PeerCommunicationThread(&context);

            DeleteCriticalSection(
                &context.socketSendLock
            );
        }
        else
        {
            printf(
                "Queue synchronization interrupted.\n"
            );
        }

        // Zaustavljanje pomocne niti.

        SetEvent(finishedEvent);

        WaitForSingleObject(
            stopThread,
            INFINITE
        );

        CloseHandle(stopThread);
        CloseHandle(finishedEvent);

        shutdown(peerSocket, SD_BOTH);

        closesocket(peerSocket);

        printf("Peer connection closed.\n");

        if (StopRequested(reconnect->stopEvent))
            break;

        printf(
            "Peer disconnected. Reconnecting...\n"
        );

        WaitForSingleObject(
            reconnect->stopEvent,
            PEER_RECONNECT_DELAY
        );
    }

    if (peerListener != INVALID_SOCKET)
    {
        closesocket(peerListener);
    }

    InterlockedExchange(
        &reconnect->running, 0
    );

    printf("Peer reconnection thread stopped.\n");

    return 0;
}
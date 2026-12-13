#include "PeerConnection.h"
#include "PeerSender.h"
#include "PeerReciever.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>

SOCKET CreatePeerListener(
    unsigned short port)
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
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_ANY);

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

    printf(
        "Peer listener started on port %u\n",
        (unsigned int)port
    );

    return listenSocket;
}

SOCKET AcceptPeerConnection(
    SOCKET listenSocket)
{
    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    SOCKET peerSocket = accept(
        listenSocket,
        nullptr,
        nullptr
    );

    if (peerSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    if (!EnableKeepAlive(peerSocket))
    {
        printf("Keep-alive configuration failed.\n");

        closesocket(peerSocket);

        return INVALID_SOCKET;
    }

    printf("TCP keep-alive enabled.\n");
    printf("Peer service connected.\n");

    return peerSocket;
}

SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port)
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

    if (connect(
        peerSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    if (!EnableKeepAlive(peerSocket))
    {
        printf("Keep-alive configuration failed.\n");

        closesocket(peerSocket);

        return INVALID_SOCKET;
    }

    printf("TCP keep-alive enabled.\n");
    printf("Connected to peer service.\n");

    return peerSocket;
}

DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter)
{
    PeerContext* context =
        (PeerContext*)parameter;

    if (context == nullptr)
        return 1;

    HANDLE sender = CreateThread(
        nullptr,
        0,
        PeerSenderThread,
        context,
        0,
        nullptr
    );

    HANDLE receiver = CreateThread(
        nullptr,
        0,
        PeerReceiverThread,
        context,
        0,
        nullptr
    );

    if (sender == nullptr ||
        receiver == nullptr)
    {
        InterlockedExchange(
            &context->running, 0
        );

        SetEvent(context->sendEvent);

        shutdown(context->socket, SD_BOTH);
    }

    if (sender != nullptr)
    {
        WaitForSingleObject(
            sender, INFINITE
        );

        CloseHandle(sender);
    }

    if (receiver != nullptr)
    {
        WaitForSingleObject(
            receiver, INFINITE
        );

        CloseHandle(receiver);
    }

    closesocket(context->socket);

    printf("Peer connection closed.\n");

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
        reconnect->manager == nullptr)
    {
        return 1;
    }

    SOCKET peerListener = INVALID_SOCKET;

    while (InterlockedCompareExchange(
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
                printf("Waiting for peer service...\n");

                peerSocket =
                    AcceptPeerConnection(peerListener);

                if (peerSocket == INVALID_SOCKET)
                {
                    closesocket(peerListener);

                    peerListener = INVALID_SOCKET;
                }
            }
        }
        else if (reconnect->mode == 2)
        {
            printf("Connecting to peer service...\n");

            peerSocket = ConnectToPeer(
                reconnect->ipAddress,
                PEER_PORT
            );
        }
        else
        {
            break;
        }

        if (peerSocket == INVALID_SOCKET)
        {
            printf(
                "Connection unavailable. Retrying...\n"
            );

            Sleep(PEER_RECONNECT_DELAY);

            continue;
        }

        // Ponovno slanje nepotvrdjenih poruka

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

        printf("Peer communication started.\n");

        PeerCommunicationThread(&context);

        DeleteCriticalSection(
            &context.socketSendLock
        );

        printf(
            "Peer disconnected. Reconnecting...\n"
        );

        Sleep(PEER_RECONNECT_DELAY);
    }

    if (peerListener != INVALID_SOCKET)
    {
        closesocket(peerListener);
    }

    return 0;
}
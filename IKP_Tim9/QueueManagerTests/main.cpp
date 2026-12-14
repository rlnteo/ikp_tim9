
#include "../MQService/QueueManager.h"
#include "../Common/Protocol.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <thread>

int main()
{
    QueueManager manager;
    assert(InitQueueManager(&manager));

    printf("Test 1: Initialization PASSED\n");

    MessageQueue* q1 = nullptr;

    assert(AttachProcess(
        &manager, "Q1", &q1
    ) == ATTACH_SUCCESS);

    assert(q1 != nullptr);
    assert(q1->processAttached);
    assert(manager.map.count == 1);

    printf("Test 2: First attach PASSED\n");

    MessageQueue* duplicate = nullptr;

    assert(AttachProcess(
        &manager, "Q1", &duplicate
    ) == ATTACH_ALREADY_ATTACHED);

    assert(duplicate == nullptr);
    assert(manager.map.count == 1);

    printf("Test 3: Duplicate attach PASSED\n");

    MessageQueue* q2 = nullptr;

    assert(AttachProcess(
        &manager, "Q2", &q2
    ) == ATTACH_SUCCESS);

    assert(q1 != q2);
    assert(manager.map.count == 2);

    printf("Test 4: Different queues PASSED\n");

    DetachProcess(q1);
    assert(!q1->processAttached);

    printf("Test 5: Detach PASSED\n");

    MessageQueue* reattached = nullptr;

    assert(AttachProcess(
        &manager, "Q1", &reattached
    ) == ATTACH_SUCCESS);

    assert(reattached == q1);

    printf("Test 6: Reattach PASSED\n");

    MessageQueue* invalid = nullptr;

    assert(AttachProcess(
        &manager, "", &invalid
    ) == ATTACH_INVALID_NAME);

    assert(AttachProcess(
        &manager, nullptr, &invalid
    ) == ATTACH_INVALID_NAME);

    printf("Test 7: Invalid names PASSED\n");

    assert(StoreIncomingMessage(
        q1, 1, "Hello", 5
    ) == QUEUE_RECEIVE_SUCCESS);

    DetachProcess(q1);

    assert(q1->receivedMessages.count == 1);

    assert(AttachProcess(
        &manager, "Q1", &reattached
    ) == ATTACH_SUCCESS);

    assert(reattached->receivedMessages.count == 1);

    printf("Test 8: Message preservation PASSED\n");

    AttachResult result1;
    AttachResult result2;

    MessageQueue* threadQueue1 = nullptr;
    MessageQueue* threadQueue2 = nullptr;

    std::thread t1([&]()
        {
            result1 = AttachProcess(
                &manager,
                "ConcurrentQueue",
                &threadQueue1
            );
        });

    std::thread t2([&]()
        {
            result2 = AttachProcess(
                &manager,
                "ConcurrentQueue",
                &threadQueue2
            );
        });

    t1.join();
    t2.join();

    assert(
        (result1 == ATTACH_SUCCESS &&
            result2 == ATTACH_ALREADY_ATTACHED)
        ||
        (result2 == ATTACH_SUCCESS &&
            result1 == ATTACH_ALREADY_ATTACHED)
    );

    printf("Test 9: Concurrent attach PASSED\n");

    DetachProcess(q1);
    DetachProcess(q2);

    DetachProcess(
        threadQueue1 != nullptr
        ? threadQueue1 : threadQueue2
    );

    // Test 10 - Outgoing messages

    MessageQueue* sendQueue = nullptr;

    assert(AttachProcess(
        &manager, "SendQueue", &sendQueue
    ) == ATTACH_SUCCESS);

    uint32_t sequence = 0;

    assert(EnqueueOutgoingMessage(
        sendQueue, "Hello", 5, &sequence
    ) == QUEUE_SEND_SUCCESS);

    assert(sequence == 1);
    assert(sendQueue->sentMessages.count == 1);
    assert(sendQueue->sentMessages.totalBytes == 5);

    assert(EnqueueOutgoingMessage(
        sendQueue, "World", 5, &sequence
    ) == QUEUE_SEND_SUCCESS);

    assert(sequence == 2);
    assert(sendQueue->sentMessages.count == 2);
    assert(sendQueue->sentMessages.totalBytes == 10);
    assert(sendQueue->nextSequenceNumber == 3);

    assert(sendQueue->nextToSend ==
        sendQueue->sentMessages.head);

    printf("Test 10: Outgoing messages PASSED\n");

    // Test 11 - Invalid messages

    assert(EnqueueOutgoingMessage(
        sendQueue, nullptr, 5, &sequence
    ) == QUEUE_SEND_INVALID_MESSAGE);

    assert(EnqueueOutgoingMessage(
        sendQueue, "Hello", 0, &sequence
    ) == QUEUE_SEND_INVALID_MESSAGE);

    assert(EnqueueOutgoingMessage(
        sendQueue, "Hello",
        MAX_MESSAGE_SIZE + 1, &sequence
    ) == QUEUE_SEND_INVALID_MESSAGE);

    printf("Test 11: Invalid messages PASSED\n");

    // Test 12 - Memory limit

    sendQueue->memoryLimit = 12;

    assert(EnqueueOutgoingMessage(
        sendQueue, "ABC", 3, &sequence
    ) == QUEUE_SEND_FULL);

    assert(sendQueue->sentMessages.count == 2);
    assert(sendQueue->nextSequenceNumber == 3);

    assert(EnqueueOutgoingMessage(
        sendQueue, "AB", 2, &sequence
    ) == QUEUE_SEND_SUCCESS);

    assert(sequence == 3);
    assert(sendQueue->sentMessages.totalBytes == 12);

    printf("Test 12: Memory limit PASSED\n");

    // Test 13 - Detached process

    DetachProcess(sendQueue);

    assert(EnqueueOutgoingMessage(
        sendQueue, "Test", 4, &sequence
    ) == QUEUE_SEND_NOT_ATTACHED);

    assert(sendQueue->sentMessages.count == 3);

    printf("Test 13: Detached process PASSED\n");

    // Test 14 - Incoming messages

    MessageQueue* incomingQueue =
        GetOrCreateQueue(
            &manager, "IncomingQueue"
        );

    assert(incomingQueue != nullptr);
    assert(!incomingQueue->processAttached);

    assert(StoreIncomingMessage(
        incomingQueue, 1, "Hello", 5
    ) == QUEUE_RECEIVE_SUCCESS);

    assert(incomingQueue->receivedMessages.count == 1);
    assert(incomingQueue->nextExpectedSequence == 2);

    printf("Test 14: Incoming messages PASSED\n");

    // Test 15 - Duplicate message

    assert(StoreIncomingMessage(
        incomingQueue, 1, "Hello", 5
    ) == QUEUE_RECEIVE_DUPLICATE);

    assert(incomingQueue->receivedMessages.count == 1);
    assert(incomingQueue->nextExpectedSequence == 2);

    printf("Test 15: Duplicate message PASSED\n");

    // Test 16 - Out of order message

    assert(StoreIncomingMessage(
        incomingQueue, 3, "Third", 5
    ) == QUEUE_RECEIVE_OUT_OF_ORDER);

    assert(incomingQueue->receivedMessages.count == 1);
    assert(incomingQueue->nextExpectedSequence == 2);

    printf("Test 16: Out of order message PASSED\n");

    // Test 17 - Correct message order

    assert(StoreIncomingMessage(
        incomingQueue, 2, "World", 5
    ) == QUEUE_RECEIVE_SUCCESS);

    assert(incomingQueue->receivedMessages.count == 2);
    assert(incomingQueue->nextExpectedSequence == 3);

    assert(incomingQueue->receivedMessages.head
        ->sequenceNumber == 1);

    assert(incomingQueue->receivedMessages.tail
        ->sequenceNumber == 2);

    printf("Test 17: Correct message order PASSED\n");

    // Test 18 - Invalid incoming message

    assert(StoreIncomingMessage(
        incomingQueue, 0, "Hello", 5
    ) == QUEUE_RECEIVE_INVALID);

    assert(StoreIncomingMessage(
        incomingQueue, 3, nullptr, 5
    ) == QUEUE_RECEIVE_INVALID);

    assert(StoreIncomingMessage(
        incomingQueue, 3, "Hello", 0
    ) == QUEUE_RECEIVE_INVALID);

    assert(incomingQueue->receivedMessages.count == 2);

    printf("Test 18: Invalid incoming message PASSED\n");

    // Test 19 - Copy and advance

    char buffer[128] = {};
    uint32_t copiedSequence = 0;
    uint32_t copiedSize = 0;

    assert(CopyOutgoingMessage(
        sendQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 1);
    assert(copiedSize == 5);
    assert(memcmp(buffer, "Hello", 5) == 0);

    assert(AdvanceOutgoingMessage(
        sendQueue, 1
    ));

    assert(sendQueue->highestSentSequence == 1);

    assert(CopyOutgoingMessage(
        sendQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 2);
    assert(copiedSize == 5);
    assert(memcmp(buffer, "World", 5) == 0);

    assert(AdvanceOutgoingMessage(
        sendQueue, 2
    ));

    assert(sendQueue->highestSentSequence == 2);
    assert(sendQueue->sentMessages.count == 3);

    printf("Test 19: Copy and advance PASSED\n");

    // Test 20 - Invalid ACK

    assert(!AcknowledgeOutgoingMessages(
        sendQueue, 0
    ));

    assert(!AcknowledgeOutgoingMessages(
        sendQueue, 3
    ));

    assert(!AcknowledgeOutgoingMessages(
        sendQueue, 100
    ));

    assert(sendQueue->sentMessages.count == 3);
    assert(sendQueue->lastAcknowledgedSequence == 0);

    printf("Test 20: Invalid ACK PASSED\n");

    // Test 21 - Cumulative ACK

    assert(AcknowledgeOutgoingMessages(
        sendQueue, 2
    ));

    assert(sendQueue->sentMessages.count == 1);
    assert(sendQueue->sentMessages.totalBytes == 2);

    assert(sendQueue->sentMessages.head
        ->sequenceNumber == 3);

    assert(sendQueue->lastAcknowledgedSequence == 2);

    assert(sendQueue->nextToSend ==
        sendQueue->sentMessages.head);

    printf("Test 21: Cumulative ACK PASSED\n");

    // Test 22 - Duplicate ACK

    assert(AcknowledgeOutgoingMessages(
        sendQueue, 2
    ));

    assert(AcknowledgeOutgoingMessages(
        sendQueue, 1
    ));

    assert(sendQueue->sentMessages.count == 1);
    assert(sendQueue->sentMessages.totalBytes == 2);
    assert(sendQueue->lastAcknowledgedSequence == 2);

    printf("Test 22: Duplicate ACK PASSED\n");

    // Test 23 - Memory released after ACK

    assert(AttachProcess(
        &manager, "SendQueue", &reattached
    ) == ATTACH_SUCCESS);

    assert(reattached == sendQueue);

    assert(EnqueueOutgoingMessage(
        sendQueue, "0123456789", 10, &sequence
    ) == QUEUE_SEND_SUCCESS);

    assert(sequence == 4);
    assert(sendQueue->sentMessages.totalBytes == 12);

    assert(EnqueueOutgoingMessage(
        sendQueue, "X", 1, &sequence
    ) == QUEUE_SEND_FULL);

    printf("Test 23: Memory released after ACK PASSED\n");

    // Test 24 - Complete acknowledgement

    assert(CopyOutgoingMessage(
        sendQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 3);

    assert(AdvanceOutgoingMessage(
        sendQueue, 3
    ));

    assert(CopyOutgoingMessage(
        sendQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 4);

    assert(AdvanceOutgoingMessage(
        sendQueue, 4
    ));

    assert(AcknowledgeOutgoingMessages(
        sendQueue, 4
    ));

    assert(sendQueue->sentMessages.count == 0);
    assert(sendQueue->sentMessages.totalBytes == 0);
    assert(sendQueue->sentMessages.head == nullptr);
    assert(sendQueue->sentMessages.tail == nullptr);
    assert(sendQueue->nextToSend == nullptr);
    assert(sendQueue->lastAcknowledgedSequence == 4);
    assert(sendQueue->nextSequenceNumber == 5);

    printf("Test 24: Complete acknowledgement PASSED\n");

    // Test 25 - Last received sequence

    assert(GetLastReceivedSequence(
        incomingQueue
    ) == 2);

    assert(StoreIncomingMessage(
        incomingQueue, 2, "World", 5
    ) == QUEUE_RECEIVE_DUPLICATE);

    assert(GetLastReceivedSequence(
        incomingQueue
    ) == 2);

    printf("Test 25: Last received sequence PASSED\n");

    // Test 26 - Existing queue lookup

    size_t oldCount = manager.map.count;

    assert(GetExistingQueue(
        &manager, "IncomingQueue"
    ) == incomingQueue);

    assert(GetExistingQueue(
        &manager, "NonExistingQueue"
    ) == nullptr);

    assert(manager.map.count == oldCount);

    printf("Test 26: Existing queue lookup PASSED\n");

    // Test 27 - Local process acknowledgement

    MessageQueue* attachedIncoming = nullptr;

    assert(AttachProcess(
        &manager,
        "IncomingQueue",
        &attachedIncoming
    ) == ATTACH_SUCCESS);

    assert(attachedIncoming == incomingQueue);

    assert(CopyIncomingMessage(
        incomingQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 1);
    assert(copiedSize == 5);
    assert(memcmp(buffer, "Hello", 5) == 0);

    assert(!AcknowledgeIncomingMessage(
        incomingQueue, 2
    ));

    assert(AcknowledgeIncomingMessage(
        incomingQueue, 1
    ));

    assert(incomingQueue->receivedMessages.count == 1);
    assert(incomingQueue->receivedMessages.totalBytes == 5);

    assert(incomingQueue
        ->lastProcessAcknowledgedSequence == 1);

    assert(CopyIncomingMessage(
        incomingQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 2);
    assert(memcmp(buffer, "World", 5) == 0);

    assert(AcknowledgeIncomingMessage(
        incomingQueue, 2
    ));

    assert(incomingQueue->receivedMessages.count == 0);

    assert(incomingQueue
        ->lastProcessAcknowledgedSequence == 2);

    assert(!AcknowledgeIncomingMessage(
        incomingQueue, 2
    ));

    assert(GetLastReceivedSequence(
        incomingQueue
    ) == 2);

    assert(StoreIncomingMessage(
        incomingQueue, 1, "Hello", 5
    ) == QUEUE_RECEIVE_DUPLICATE);

    assert(incomingQueue->receivedMessages.count == 0);

    printf("Test 27: Local process ACK PASSED\n");

    // Test 28 - Sliding window

    MessageQueue* windowQueue = nullptr;

    assert(AttachProcess(
        &manager,
        "WindowQueue",
        &windowQueue
    ) == ATTACH_SUCCESS);

    for (uint32_t i = 1;
        i <= PROTOCOL_WINDOW_SIZE + 1;
        i++)
    {
        assert(EnqueueOutgoingMessage(
            windowQueue,
            "X",
            1,
            &sequence
        ) == QUEUE_SEND_SUCCESS);

        assert(sequence == i);
    }

    for (uint32_t i = 1;
        i <= PROTOCOL_WINDOW_SIZE;
        i++)
    {
        assert(CopyOutgoingMessage(
            windowQueue,
            &copiedSequence,
            buffer,
            sizeof(buffer),
            &copiedSize
        ));

        assert(copiedSequence == i);

        assert(AdvanceOutgoingMessage(
            windowQueue, i
        ));
    }

    assert(!CopyOutgoingMessage(
        windowQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(windowQueue->sentMessages.count ==
        PROTOCOL_WINDOW_SIZE + 1);

    assert(AcknowledgeOutgoingMessages(
        windowQueue,
        PROTOCOL_WINDOW_SIZE
    ));

    assert(windowQueue->sentMessages.count == 1);

    assert(CopyOutgoingMessage(
        windowQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence ==
        PROTOCOL_WINDOW_SIZE + 1);

    assert(AdvanceOutgoingMessage(
        windowQueue,
        copiedSequence
    ));

    assert(AcknowledgeOutgoingMessages(
        windowQueue,
        copiedSequence
    ));

    assert(windowQueue->sentMessages.count == 0);
    assert(windowQueue->sentMessages.totalBytes == 0);

    printf("Test 28: Sliding window PASSED\n");

    // Test 29 - Reset unacknowledged messages

    MessageQueue* resetQueue = nullptr;

    assert(AttachProcess(
        &manager,
        "ResetQueue",
        &resetQueue
    ) == ATTACH_SUCCESS);

    for (uint32_t i = 1; i <= 3; i++)
    {
        assert(EnqueueOutgoingMessage(
            resetQueue,
            "Test",
            4,
            &sequence
        ) == QUEUE_SEND_SUCCESS);

        assert(sequence == i);
    }

    for (uint32_t i = 1; i <= 3; i++)
    {
        assert(CopyOutgoingMessage(
            resetQueue,
            &copiedSequence,
            buffer,
            sizeof(buffer),
            &copiedSize
        ));

        assert(copiedSequence == i);

        assert(AdvanceOutgoingMessage(
            resetQueue, i
        ));
    }

    assert(AcknowledgeOutgoingMessages(
        resetQueue, 1
    ));

    assert(resetQueue->sentMessages.count == 2);
    assert(resetQueue->sentMessages.totalBytes == 8);
    assert(resetQueue->nextToSend == nullptr);

    ResetOutgoingMessages(&manager);

    assert(resetQueue->nextToSend ==
        resetQueue->sentMessages.head);

    assert(resetQueue->nextToSend
        ->sequenceNumber == 2);

    assert(resetQueue->lastAcknowledgedSequence == 1);
    assert(resetQueue->highestSentSequence == 3);
    assert(resetQueue->nextSequenceNumber == 4);

    assert(resetQueue->sentMessages.count == 2);
    assert(resetQueue->sentMessages.totalBytes == 8);

    printf("Test 29: Reset outgoing messages PASSED\n");

    // Test 30 - Retransmission

    for (uint32_t i = 2; i <= 3; i++)
    {
        assert(CopyOutgoingMessage(
            resetQueue,
            &copiedSequence,
            buffer,
            sizeof(buffer),
            &copiedSize
        ));

        assert(copiedSequence == i);
        assert(copiedSize == 4);
        assert(memcmp(buffer, "Test", 4) == 0);

        assert(AdvanceOutgoingMessage(
            resetQueue, i
        ));
    }

    assert(AcknowledgeOutgoingMessages(
        resetQueue, 3
    ));

    assert(resetQueue->sentMessages.count == 0);
    assert(resetQueue->sentMessages.totalBytes == 0);
    assert(resetQueue->nextToSend == nullptr);

    printf("Test 30: Retransmission PASSED\n");

    // Test 31 - Lost ACK recovery

    MessageQueue* ackSender = nullptr;

    assert(AttachProcess(
        &manager,
        "AckSender",
        &ackSender
    ) == ATTACH_SUCCESS);

    MessageQueue* ackReceiver =
        GetOrCreateQueue(
            &manager,
            "AckReceiver"
        );

    assert(ackReceiver != nullptr);

    assert(EnqueueOutgoingMessage(
        ackSender,
        "LostACK",
        7,
        &sequence
    ) == QUEUE_SEND_SUCCESS);

    assert(CopyOutgoingMessage(
        ackSender,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(AdvanceOutgoingMessage(
        ackSender,
        copiedSequence
    ));

    assert(StoreIncomingMessage(
        ackReceiver,
        copiedSequence,
        buffer,
        copiedSize
    ) == QUEUE_RECEIVE_SUCCESS);

    assert(ackReceiver->receivedMessages.count == 1);
    assert(ackSender->sentMessages.count == 1);

    // Poruka jos nije potvrdjena od procesa.

    assert(GetPendingPeerAck(ackReceiver) == 0);

    MessageQueue* attachedAckReceiver = nullptr;

    assert(AttachProcess(
        &manager,
        "AckReceiver",
        &attachedAckReceiver
    ) == ATTACH_SUCCESS);

    assert(CopyIncomingMessage(
        ackReceiver,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(AcknowledgeIncomingMessage(
        ackReceiver,
        copiedSequence
    ));

    assert(GetPendingPeerAck(ackReceiver) == 1);

    // Simulacija izgubljenog ACK-a.

    MarkPeerAckSent(ackReceiver, 1);

    assert(GetPendingPeerAck(ackReceiver) == 0);
    assert(ackSender->sentMessages.count == 1);

    ResetOutgoingMessages(&manager);

    assert(GetPendingPeerAck(ackReceiver) == 1);

    assert(CopyOutgoingMessage(
        ackSender,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 1);

    assert(AdvanceOutgoingMessage(
        ackSender,
        copiedSequence
    ));

    assert(StoreIncomingMessage(
        ackReceiver,
        copiedSequence,
        buffer,
        copiedSize
    ) == QUEUE_RECEIVE_DUPLICATE);

    assert(ackReceiver->receivedMessages.count == 0);

    uint32_t recoveredAck =
        GetPendingPeerAck(ackReceiver);

    assert(recoveredAck == 1);

    assert(AcknowledgeOutgoingMessages(
        ackSender,
        recoveredAck
    ));

    MarkPeerAckSent(
        ackReceiver,
        recoveredAck
    );

    assert(ackSender->sentMessages.count == 0);
    assert(ackSender->sentMessages.totalBytes == 0);

    printf("Test 31: Lost ACK recovery PASSED\n");

    // Test 32 - No premature ACK

    MessageQueue* delayedQueue = nullptr;

    assert(AttachProcess(
        &manager,
        "DelayedAckQueue",
        &delayedQueue
    ) == ATTACH_SUCCESS);

    assert(StoreIncomingMessage(
        delayedQueue, 1, "First", 5
    ) == QUEUE_RECEIVE_SUCCESS);

    assert(StoreIncomingMessage(
        delayedQueue, 2, "Second", 6
    ) == QUEUE_RECEIVE_SUCCESS);

    assert(GetLastReceivedSequence(
        delayedQueue
    ) == 2);

    assert(delayedQueue
        ->lastProcessAcknowledgedSequence == 0);

    assert(GetPendingPeerAck(delayedQueue) == 0);

    assert(CopyIncomingMessage(
        delayedQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 1);

    // Samo kopiranje poruke ne proizvodi ACK.

    assert(GetPendingPeerAck(delayedQueue) == 0);

    printf("Test 32: No premature ACK PASSED\n");

    // Test 33 - Process cumulative ACK

    assert(AcknowledgeIncomingMessage(
        delayedQueue, 1
    ));

    assert(GetPendingPeerAck(delayedQueue) == 1);

    assert(CopyIncomingMessage(
        delayedQueue,
        &copiedSequence,
        buffer,
        sizeof(buffer),
        &copiedSize
    ));

    assert(copiedSequence == 2);

    assert(AcknowledgeIncomingMessage(
        delayedQueue, 2
    ));

    assert(GetPendingPeerAck(delayedQueue) == 2);

    assert(delayedQueue
        ->lastProcessAcknowledgedSequence == 2);

    assert(delayedQueue->receivedMessages.count == 0);

    printf("Test 33: Process cumulative ACK PASSED\n");

    // Test 34 - ACK tracking

    MarkPeerAckSent(delayedQueue, 1);

    assert(delayedQueue->lastPeerAckSent == 1);
    assert(GetPendingPeerAck(delayedQueue) == 2);

    MarkPeerAckSent(delayedQueue, 100);

    assert(delayedQueue->lastPeerAckSent == 1);

    MarkPeerAckSent(delayedQueue, 2);

    assert(delayedQueue->lastPeerAckSent == 2);
    assert(GetPendingPeerAck(delayedQueue) == 0);

    MarkPeerAckSent(delayedQueue, 1);

    assert(delayedQueue->lastPeerAckSent == 2);

    printf("Test 34: ACK tracking PASSED\n");

    // Test 35 - ACK retransmission

    assert(StoreIncomingMessage(
        delayedQueue, 1, "First", 5
    ) == QUEUE_RECEIVE_DUPLICATE);

    assert(delayedQueue->receivedMessages.count == 0);

    assert(GetPendingPeerAck(delayedQueue) == 2);

    MarkPeerAckSent(delayedQueue, 2);

    assert(GetPendingPeerAck(delayedQueue) == 0);

    ResetOutgoingMessages(&manager);

    assert(GetPendingPeerAck(delayedQueue) == 2);

    assert(delayedQueue
        ->lastProcessAcknowledgedSequence == 2);

    assert(delayedQueue->receivedMessages.count == 0);

    printf("Test 35: ACK retransmission PASSED\n");

    // Test 36 - Cleanup

    ClearQueueManager(&manager);

    printf("Test 36: Cleanup PASSED\n");

    printf("\nALL QUEUE MANAGER TESTS PASSED!\n");

    return 0;
}

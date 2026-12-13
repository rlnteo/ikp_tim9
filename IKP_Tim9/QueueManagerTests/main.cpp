#include "../MQService/QueueManager.h"
#include <assert.h>
#include <stdio.h>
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

    assert(AppendMessage(
        &q1->receivedMessages,
        1, "Hello", 5
    ));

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
                &manager, "ConcurrentQueue",
                &threadQueue1
            );
        });

    std::thread t2([&]()
        {
            result2 = AttachProcess(
                &manager, "ConcurrentQueue",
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
    ClearQueueManager(&manager);
    printf("Test 14: Cleanup PASSED\n");

    printf("\nALL QUEUE MANAGER TESTS PASSED!\n");

    return 0;
}
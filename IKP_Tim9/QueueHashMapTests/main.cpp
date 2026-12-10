#include "../Common/QueueHashMap.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>

void TestInit()
{
    QueueHashMap map;

    InitHashMap(&map);

    assert(map.count == 0);

    for (size_t i = 0; i < HASH_BUCKET_COUNT; i++)
    {
        assert(map.buckets[i] == nullptr);
    }

    ClearHashMap(&map);

    printf("Test 1 - Initialization: PASSED\n");
}

void TestInsertAndFind()
{
    QueueHashMap map;
    InitHashMap(&map);

    MessageQueue* queue = InsertQueue(&map, "Q1");

    assert(queue != nullptr);
    assert(map.count == 1);
    assert(strcmp(queue->name, "Q1") == 0);

    assert(FindQueue(&map, "Q1") == queue);
    assert(FindQueue(&map, "Q2") == nullptr);

    assert(queue->nextSequenceNumber == 1);
    assert(queue->nextExpectedSequence == 1);
    assert(queue->lastAcknowledgedSequence == 0);

    ClearHashMap(&map);

    printf("Test 2 - Insert and find: PASSED\n");
}

void TestDuplicate()
{
    QueueHashMap map;
    InitHashMap(&map);

    MessageQueue* first = InsertQueue(&map, "Q1");
    MessageQueue* second = InsertQueue(&map, "Q1");

    assert(first != nullptr);
    assert(first == second);
    assert(map.count == 1);

    ClearHashMap(&map);

    printf("Test 3 - Duplicate queue: PASSED\n");
}

void TestInvalidNames()
{
    QueueHashMap map;
    InitHashMap(&map);

    assert(InsertQueue(&map, nullptr) == nullptr);
    assert(InsertQueue(&map, "") == nullptr);

    char longName[33];

    memset(longName, 'A', 32);
    longName[32] = '\0';

    assert(InsertQueue(&map, longName) == nullptr);
    assert(map.count == 0);

    char validName[32];

    memset(validName, 'B', 31);
    validName[31] = '\0';

    assert(InsertQueue(&map, validName) != nullptr);
    assert(map.count == 1);

    ClearHashMap(&map);

    printf("Test 4 - Name validation: PASSED\n");
}

void TestRemove()
{
    QueueHashMap map;
    InitHashMap(&map);

    assert(InsertQueue(&map, "Q1") != nullptr);
    assert(InsertQueue(&map, "Q2") != nullptr);

    assert(RemoveQueue(&map, "Q1"));
    assert(FindQueue(&map, "Q1") == nullptr);
    assert(FindQueue(&map, "Q2") != nullptr);

    assert(map.count == 1);
    assert(!RemoveQueue(&map, "Q1"));

    ClearHashMap(&map);

    printf("Test 5 - Remove queue: PASSED\n");
}

void TestActiveQueue()
{
    QueueHashMap map;
    InitHashMap(&map);

    MessageQueue* queue = InsertQueue(&map, "Q1");

    assert(queue != nullptr);

    queue->processAttached = true;

    assert(!RemoveQueue(&map, "Q1"));

    queue->processAttached = false;

    assert(RemoveQueue(&map, "Q1"));

    ClearHashMap(&map);

    printf("Test 6 - Active queue protection: PASSED\n");
}

void TestMemoryLimit()
{
    QueueHashMap map;
    InitHashMap(&map);

    MessageQueue* queue =
        InsertQueue(&map, "Q1", 10);

    assert(queue != nullptr);

    assert(!IsQueueFull(queue, 10));
    assert(IsQueueFull(queue, 11));

    assert(AppendMessage(
        &queue->sentMessages,
        1,
        "Hello",
        5
    ));

    assert(!IsQueueFull(queue, 5));
    assert(IsQueueFull(queue, 6));

    assert(!RemoveQueue(&map, "Q1"));

    ClearHashMap(&map);

    printf("Test 7 - Memory limit: PASSED\n");
}

void TestCollision()
{
    QueueHashMap map;
    InitHashMap(&map);

    char names[HASH_BUCKET_COUNT][32] = {};

    bool collisionFound = false;

    for (size_t i = 0; i <= HASH_BUCKET_COUNT; i++)
    {
        char name[32];

        sprintf_s(name, sizeof(name), "Q%zu", i);

        size_t index = HashQueueName(name);

        if (names[index][0] != '\0')
        {
            MessageQueue* first =
                InsertQueue(&map, names[index]);

            MessageQueue* second =
                InsertQueue(&map, name);

            assert(first != nullptr);
            assert(second != nullptr);
            assert(first != second);

            assert(FindQueue(&map, names[index]) == first);
            assert(FindQueue(&map, name) == second);

            assert(RemoveQueue(&map, names[index]));
            assert(FindQueue(&map, name) == second);

            collisionFound = true;

            break;
        }

        strcpy_s(names[index], 32, name);
    }

    assert(collisionFound);

    ClearHashMap(&map);

    printf("Test 8 - Hash collision: PASSED\n");
}

void TestManyQueues()
{
    QueueHashMap map;
    InitHashMap(&map);

    for (int i = 0; i < 1000; i++)
    {
        char name[32];

        sprintf_s(name, sizeof(name), "Queue%d", i);

        assert(InsertQueue(&map, name) != nullptr);
    }

    assert(map.count == 1000);

    for (int i = 0; i < 1000; i++)
    {
        char name[32];

        sprintf_s(name, sizeof(name), "Queue%d", i);

        assert(FindQueue(&map, name) != nullptr);
    }

    ClearHashMap(&map);

    assert(map.count == 0);

    for (size_t i = 0; i < HASH_BUCKET_COUNT; i++)
    {
        assert(map.buckets[i] == nullptr);
    }

    printf("Test 9 - 1000 queues and cleanup: PASSED\n");
}

int main()
{
    TestInit();
    TestInsertAndFind();
    TestDuplicate();
    TestInvalidNames();
    TestRemove();
    TestActiveQueue();
    TestMemoryLimit();
    TestCollision();
    TestManyQueues();

    printf("\nALL HASH MAP TESTS PASSED!\n");

    return 0;
}
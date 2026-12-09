#include "../Common/MessageList.h"
#include <stdio.h>
#include <assert.h>
#include <string.h>

int main()
{
    MessageList list;
    InitList(&list);

    // TEST 1 - Prazna lista
    assert(IsEmpty(&list));
    assert(list.count == 0);
    assert(list.totalBytes == 0);

    printf("TEST 1 PASSED - Empty list\n");

    // TEST 2 - Dodavanje poruka
    const char* text = "Hello";

    for (uint32_t i = 1; i <= 5; i++)
    {
        bool added = AppendMessage(
            &list, i, text, 5
        );

        assert(added);
    }

    assert(list.count == 5);
    assert(list.totalBytes == 25);
    assert(list.head->sequenceNumber == 1);
    assert(list.tail->sequenceNumber == 5);

    printf("TEST 2 PASSED - Append messages\n");

    // TEST 3 - Pristup prvoj poruci
    Message* first = PeekMessage(&list);

    assert(first != nullptr);
    assert(first->sequenceNumber == 1);
    assert(memcmp(first->data, "Hello", 5) == 0);
    assert(list.count == 5);

    printf("TEST 3 PASSED - Peek message\n");

    // TEST 4 - Kumulativna potvrda
    size_t removed = RemoveAcknowledged(&list, 3);

    assert(removed == 3);
    assert(list.count == 2);
    assert(list.totalBytes == 10);
    assert(list.head->sequenceNumber == 4);

    printf("TEST 4 PASSED - Cumulative ACK\n");

    // TEST 5 - Brisanje prve poruke
    bool success = RemoveFirst(&list);

    assert(success);
    assert(list.count == 1);
    assert(list.head->sequenceNumber == 5);

    printf("TEST 5 PASSED - Remove first\n");

    // TEST 6 - Brisanje kompletne liste
    ClearList(&list);

    assert(IsEmpty(&list));
    assert(list.head == nullptr);
    assert(list.tail == nullptr);
    assert(list.count == 0);
    assert(list.totalBytes == 0);

    printf("TEST 6 PASSED - Clear list\n");

    // TEST 7 - Kopiranje sadrzaja poruke
    char buffer[] = "ABC";

    bool added = AppendMessage(&list, 1, buffer, 3);
    assert(added);

    buffer[0] = 'X';

    assert(list.head->data[0] == 'A');

    ClearList(&list);

    printf("TEST 7 PASSED - Deep copy\n");

    // TEST 8 - Veliki broj poruka
    for (uint32_t i = 1; i <= 10000; i++)
    {
        bool added = AppendMessage(
            &list, i, text, 5
        );

        assert(added);
    }

    assert(list.count == 10000);
    assert(list.totalBytes == 50000);

    ClearList(&list);

    assert(IsEmpty(&list));

    printf("TEST 8 PASSED - 10000 messages\n");

    printf("\nALL TESTS PASSED!\n");

    return 0;
}
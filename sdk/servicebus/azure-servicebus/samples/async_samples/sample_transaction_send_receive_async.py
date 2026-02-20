#!/usr/bin/env python

"""
Sample demonstrating transaction support in Azure Service Bus (async version).

⚠️  IMPORTANT COROUTINE-SAFETY WARNING ⚠️
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
ServiceBusClient, ServiceBusSender, and ServiceBusReceiver are NOT coroutine-safe.

When using asyncio.gather() or other concurrent operations with a single client
instance, you MUST properly serialize access to the client.

Options:
1. Use separate client/sender/receiver per coroutine (preferred)
2. Use asyncio.Lock() to serialize access to a shared client
3. Create separate senders/receivers for each concurrent task

Failure to manage coroutine-safety will result in:
- Connection errors and unexpected exceptions
- Message corruption or loss
- Race conditions
- Unpredictable behavior

See TROUBLESHOOTING.md for detailed guidance on coroutine-safety management.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Transactions in Service Bus allow you to group multiple operations (send/receive/complete)
into an atomic unit where all operations either succeed together or all fail and are rolled back.

This async sample demonstrates:
1. Starting a transaction on an async sender
2. Starting a transaction on an async receiver
3. Settling messages within a transaction
4. Handling transaction rollback on errors
5. Mixed operations (receive and send in one transaction)
6. Concurrent transactions with proper coroutine-safety (using asyncio.Lock)
"""

import asyncio
import os
from azure.servicebus import ServiceBusMessage, ServiceBusTransactionContext
from azure.servicebus.aio import ServiceBusClient
from azure.identity.aio import DefaultAzureCredential

# Get connection parameters from environment
FULLY_QUALIFIED_NAMESPACE = os.getenv("SERVICEBUS_FULLY_QUALIFIED_NAMESPACE", "your-namespace.servicebus.windows.net")
QUEUE_NAME = os.getenv("SERVICEBUS_QUEUE_NAME", "myqueue")
RECEIVE_QUEUE = os.getenv("SERVICEBUS_RECEIVE_QUEUE", "input-queue")
SEND_QUEUE = os.getenv("SERVICEBUS_SEND_QUEUE", "output-queue")


async def sample_send_with_transaction(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how to send messages within a transaction asynchronously.
    
    All messages are either sent as a batch or all fail together.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the async client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the async sender
    async with client.get_queue_sender(queue_name) as sender:
        # Start a transaction
        async with sender.start_transaction() as transaction:  # type: ServiceBusTransactionContext
            # Send multiple messages within the transaction
            # If any operation fails, all messages are not sent
            for i in range(3):
                message = ServiceBusMessage(f"Async Message {i} in transaction")
                await sender.send_messages(message, transaction_context=transaction)
            
            # If we reach here without exception, the transaction will automatically
            # be committed when exiting the with block
    
    print("✓ Messages sent successfully within async transaction")


async def sample_receive_and_settle_with_transaction(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how to receive and settle messages within a transaction asynchronously.
    
    All settling operations (complete, abandon, dead-letter) are atomic.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the async client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the async receiver
    async with client.get_queue_receiver(queue_name) as receiver:
        # Receive messages
        messages = await receiver.receive_messages(max_message_count=5, max_wait_time=5)
        
        if not messages:
            print("No messages received")
            return
        
        # Start a transaction for settling multiple messages
        async with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
            for message in messages:
                try:
                    # Process the message
                    print(f"Processing (async): {message.body}")
                    
                    # Settlement within transaction
                    # All messages are either settled together or all fail
                    await receiver.complete_message(message, transaction_context=transaction)
                except Exception as e:
                    # If an error occurs, the transaction will automatically rollback
                    # Messages will not be marked as completed
                    print(f"Error processing message: {e}")
                    await receiver.dead_letter_message(
                        message,
                        reason="Processing failed",
                        error_description=str(e),
                        transaction_context=transaction,
                    )
    
    print("✓ Messages settled successfully within async transaction")


async def sample_mixed_transaction_async(
    fully_qualified_namespace: str,
    receive_queue: str,
    send_queue: str,
):
    """
    Sample showing a more complex scenario with receiving from one queue
    and sending to another within a single transaction asynchronously.
    
    This demonstrates: receive message > process > send result > complete original message
    all as an atomic transaction.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param receive_queue: The name of the queue to receive from
    :param send_queue: The name of the queue to send to
    """
    # Create the async client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get async receiver and sender
    async with client.get_queue_receiver(receive_queue) as receiver:
        async with client.get_queue_sender(send_queue) as sender:
            # Receive messages
            messages = await receiver.receive_messages(max_message_count=5, max_wait_time=5)
            
            if not messages:
                print("No messages received")
                return
            
            # Start a transaction
            async with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
                for message in messages:
                    try:
                        # Process the message
                        original_body = message.body
                        response_body = f"Async response to: {original_body}"
                        
                        # Send response message within the same transaction
                        response_message = ServiceBusMessage(response_body)
                        await sender.send_messages(response_message, transaction_context=transaction)
                        
                        # Complete the original message within the transaction
                        await receiver.complete_message(message, transaction_context=transaction)
                        
                        print(f"Processed (async): {original_body}")
                    except Exception as e:
                        # If any error occurs, both send and receive operations are rolled back
                        print(f"Error in async transaction: {e}")
                        raise


async def sample_transaction_with_error_handling_async(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how transaction errors are handled asynchronously.
    
    If an error occurs within the transaction block, the transaction
    is automatically aborted and no changes are committed.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the async client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the async receiver
    async with client.get_queue_receiver(queue_name) as receiver:
        messages = await receiver.receive_messages(max_message_count=5, max_wait_time=5)
        
        if not messages:
            print("No messages received")
            return
        
        try:
            # Start a transaction
            async with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
                for i, message in enumerate(messages):
                    print(f"Processing async message {i}: {message.body}")
                    
                    # Simulate an error condition
                    if i == 2:
                        raise ValueError("Simulated async processing error!")
                    
                    # Complete message within transaction
                    await receiver.complete_message(message, transaction_context=transaction)
                    
        except ValueError as e:
            # If an error occurs, the transaction is automatically rolled back
            # All messages will remain in the queue unmodified
            print(f"Async transaction failed and was rolled back: {e}")
            print("All messages remain in queue and can be reprocessed")


async def sample_concurrent_transactions():
    """
    Sample showing multiple concurrent transactions with proper locking.
    
    WARNING: ServiceBusSender and ServiceBusReceiver are NOT coroutine-safe.
    When using asyncio.gather() for concurrent operations, you MUST use
    asyncio.Lock() to serialize access to the client instance.
    
    See TROUBLESHOOTING.md for more details on coroutine-safety requirements.
    """
    lock = asyncio.Lock()
    
    async def send_in_transaction(sender, queue_id):
        """Send messages in a transaction with proper locking."""
        # IMPORTANT: Must acquire lock before using sender
        async with lock:
            async with sender.start_transaction() as transaction:
                for i in range(2):
                    msg = ServiceBusMessage(f"Message {i} from queue {queue_id}")
                    await sender.send_messages(msg, transaction_context=transaction)
                await asyncio.sleep(0.1)  # Simulate some processing
        print(f"✓ Queue {queue_id} transaction completed")
    
    client = ServiceBusClient(
        fully_qualified_namespace=FULLY_QUALIFIED_NAMESPACE,
        credential=DefaultAzureCredential(),
    )
    
    async with client.get_queue_sender(QUEUE_NAME) as sender:
        # Run multiple transactions concurrently WITH LOCKING
        # The lock ensures only one coroutine accesses the sender at a time
        await asyncio.gather(
            send_in_transaction(sender, 1),
            send_in_transaction(sender, 2),
            send_in_transaction(sender, 3),
        )


async def sample_concurrent_transactions_preferred_pattern():
    """
    RECOMMENDED PATTERN: Multiple concurrent transactions using separate clients.
    
    This is the PREFERRED approach for concurrent operations because each
    coroutine has its own client instance, eliminating coroutine-safety concerns.
    
    This pattern is safer and more idiomatic for asyncio applications.
    """
    async def send_messages_separate_client(queue_id):
        """
        Each coroutine creates its own client (recommended).
        
        This completely avoids coroutine-safety issues because there's no
        shared mutable state between coroutines.
        """
        # Each coroutine gets its own client instance
        client = ServiceBusClient(
            fully_qualified_namespace=FULLY_QUALIFIED_NAMESPACE,
            credential=DefaultAzureCredential(),
        )
        
        async with client.get_queue_sender(QUEUE_NAME) as sender:
            async with sender.start_transaction() as transaction:
                for i in range(2):
                    msg = ServiceBusMessage(f"Message {i} from separate client {queue_id}")
                    await sender.send_messages(msg, transaction_context=transaction)
                await asyncio.sleep(0.1)  # Simulate some processing
        
        print(f"✓ Separate client {queue_id} transaction completed")
    
    # Run multiple transactions with separate clients (no locking needed!)
    await asyncio.gather(
        send_messages_separate_client(1),
        send_messages_separate_client(2),
        send_messages_separate_client(3),
    )


async def main():
    """Main entry point for async samples."""
    print("Azure Service Bus Transaction Samples (Async)")
    print("=" * 50)
    
    try:
        # Example 1: Send messages in transaction
        print("\n1. Sending messages in a transaction...")
        await sample_send_with_transaction(FULLY_QUALIFIED_NAMESPACE, QUEUE_NAME)
        
        # Example 2: Receive and settle in transaction
        print("\n2. Receiving and settling messages in a transaction...")
        await sample_receive_and_settle_with_transaction(FULLY_QUALIFIED_NAMESPACE, QUEUE_NAME)
        
        # Example 3: Mixed operations
        print("\n3. Mixed operations (receive and send) in a transaction...")
        await sample_mixed_transaction_async(FULLY_QUALIFIED_NAMESPACE, RECEIVE_QUEUE, SEND_QUEUE)
        
        # Example 4: Error handling
        print("\n4. Transaction with error handling...")
        await sample_transaction_with_error_handling_async(FULLY_QUALIFIED_NAMESPACE, QUEUE_NAME)
        
        # Example 5a: Concurrent transactions with locking (shared client)
        print("\n5a. Concurrent transactions (using asyncio.Lock for coroutine-safety)...")
        await sample_concurrent_transactions()
        
        # Example 5b: Concurrent transactions with separate clients (PREFERRED)
        print("\n5b. Concurrent transactions (PREFERRED: using separate clients)...")
        await sample_concurrent_transactions_preferred_pattern()
        
        print("\n" + "=" * 50)
        print("✓ All async samples completed successfully!")
        
    except Exception as e:
        print(f"\n✗ Error in async samples: {e}")
        raise


if __name__ == "__main__":
    # Run the async samples
    asyncio.run(main())

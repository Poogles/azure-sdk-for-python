# Azure Service Bus Transactions

## Overview

Transactions in Azure Service Bus allow you to group multiple operations into an atomic unit where all operations either succeed together or all fail and are rolled back. This is useful for scenarios where you need to ensure consistency across multiple message operations.

## Features

- **Atomic operations**: All send/receive operations in a transaction either succeed together or fail together
- **Automatic rollback**: If any error occurs within the transaction context, all operations are automatically rolled back
- **Support for multiple operations**: Group multiple sends, completes, abandons, defers, or dead-letters
- **Cross-entity transactions**: Can span multiple queues and topics (in some scenarios)

## Basic Usage

### Sending Messages in a Transaction

```python
from azure.servicebus import ServiceBusClient, ServiceBusMessage

client = ServiceBusClient.from_connection_string(connection_string)

with client.get_queue_sender("myqueue") as sender:
    # Start a transaction
    with sender.start_transaction() as transaction:
        # Send multiple messages
        for i in range(3):
            message = ServiceBusMessage(f"Message {i}")
            sender.send_messages(message, transaction_context=transaction)
        
        # If no exceptions occur, transaction is automatically committed
        # If an exception occurs, transaction is rolled back
```

### Receiving and Settling Messages in a Transaction

```python
with client.get_queue_receiver("myqueue") as receiver:
    # Start a transaction
    with receiver.start_transaction() as transaction:
        # Receive and process messages
        messages = receiver.receive_messages(max_message_count=5)
        
        for message in messages:
            # Process the message
            process_message(message)
            
            # Complete the message within the transaction
            receiver.complete_message(message, transaction_context=transaction)
        
        # All messages are completed atomically
```

### Settlement Operations

All settlement operations support transactions:

- `complete_message(message, transaction_context=transaction)`
- `abandon_message(message, transaction_context=transaction)`
- `defer_message(message, transaction_context=transaction)`
- `dead_letter_message(message, reason="...", error_description="...", transaction_context=transaction)`

## Advanced Scenarios

### Mixed Operations (Receive and Send in One Transaction)

```python
with client.get_queue_receiver("input-queue") as receiver:
    with client.get_queue_sender("output-queue") as sender:
        with receiver.start_transaction() as transaction:
            # Receive a message
            messages = receiver.receive_messages(max_message_count=1)
            
            for message in messages:
                # Process and send result
                result = process_message(message)
                response = ServiceBusMessage(result)
                
                # Both operations are in the same transaction
                sender.send_messages(response, transaction_context=transaction)
                receiver.complete_message(message, transaction_context=transaction)
```

### Error Handling

Transactions automatically rollback on any exception:

```python
with receiver.start_transaction() as transaction:
    for message in messages:
        try:
            process_message(message)
            receiver.complete_message(message, transaction_context=transaction)
        except Exception as e:
            # Transaction will be rolled back when exiting the block
            # The message remains in the queue
            print(f"Error: {e}")
            raise
```

## Transaction Context States

The `ServiceBusTransactionContext` object tracks transaction state:

- `is_transactional`: Boolean indicating if transaction is active
- `was_committed`: Boolean indicating if transaction was successfully committed
- `was_rolled_back`: Boolean indicating if transaction was rolled back
- `transaction_id`: The transaction ID assigned by the broker

## Best Practices

1. **Keep transactions short**: Don't perform long operations within a transaction
2. **Error handling**: Always implement proper error handling within transaction blocks
3. **Idempotency**: Design message processing to be idempotent, as transactions may need to be retried
4. **Monitoring**: Monitor transaction success/failure rates
5. **Resource limits**: Be aware of transaction size limits imposed by the service

## Async/Await Support

Transactions are fully supported in async operations using the same API pattern:

```python
import asyncio
from azure.servicebus.aio import ServiceBusClient

async def send_in_transaction():
    async with client.get_queue_sender("myqueue") as sender:
        async with sender.start_transaction() as transaction:
            for i in range(3):
                message = ServiceBusMessage(f"Message {i}")
                await sender.send_messages(message, transaction_context=transaction)

asyncio.run(send_in_transaction())
```

### ⚠️ IMPORTANT: Coroutine-Safety for Concurrent Transactions

**ServiceBusClient**, **ServiceBusSender**, and **ServiceBusReceiver** are **NOT coroutine-safe**.

If you need to run multiple transactions concurrently using `asyncio.gather()`, you have three options:

#### Option 1: Use Separate Client Instances (RECOMMENDED)
```python
async def concurrent_transactions():
    async def send_messages(queue_id):
        # Each coroutine gets its own client instance
        client = ServiceBusClient(...)
        async with client.get_queue_sender("myqueue") as sender:
            async with sender.start_transaction() as transaction:
                msg = ServiceBusMessage(f"Message from {queue_id}")
                await sender.send_messages(msg, transaction_context=transaction)
    
    # Multiple transactions run safely with separate clients
    await asyncio.gather(
        send_messages(1),
        send_messages(2),
        send_messages(3),
    )
```

#### Option 2: Use asyncio.Lock() to Serialize Access
```python
lock = asyncio.Lock()

async def concurrent_transactions():
    async def send_with_lock(queue_id):
        async with lock:  # Serialize access to the shared client
            async with sender.start_transaction() as transaction:
                msg = ServiceBusMessage(f"Message from {queue_id}")
                await sender.send_messages(msg, transaction_context=transaction)
    
    async with client.get_queue_sender("myqueue") as sender:
        await asyncio.gather(
            send_with_lock(1),
            send_with_lock(2),
            send_with_lock(3),
        )
```

#### Option 3: Use Separate Sender/Receiver Instances
```python
async def concurrent_transactions():
    async def send_messages(queue_id):
        async with client.get_queue_sender("myqueue") as sender:
            async with sender.start_transaction() as transaction:
                msg = ServiceBusMessage(f"Message from {queue_id}")
                await sender.send_messages(msg, transaction_context=transaction)
    
    # Create separate sender instances for each task
    await asyncio.gather(
        send_messages(1),
        send_messages(2),
        send_messages(3),
    )
```

For more information on coroutine-safety issues and best practices, see the [TROUBLESHOOTING.md](TROUBLESHOOTING.md) guide.

## Limitations

- Transaction size limits apply (refer to Service Bus documentation)
- Transaction timeout limits apply
- Not all operations may participate in all transaction types
- Some entity configurations may have restrictions on transactional operations

## Troubleshooting

### Transactions Timing Out

If transactions are timing out:
- Reduce the number of operations per transaction
- Optimize message processing logic
- Consider batch processing instead

### Transaction Rollback

If transactions are rolling back unexpectedly:
- Check exception logs for the specific error
- Verify transaction context is being passed correctly
- Ensure messages meet size requirements

## Examples

See the following samples for complete examples:

- `sample_transaction_send_receive.py`: Comprehensive transaction examples
- `sample_code_servicebus.py`: Basic transaction usage patterns

## See Also

- [Azure Service Bus Documentation](https://docs.microsoft.com/azure/service-bus-messaging/)
- [ServiceBusTransactionContext API Reference](../api/servicebus/transaction_context.rst)
- [Transactions in Service Bus](https://docs.microsoft.com/azure/service-bus-messaging/service-bus-transactions)

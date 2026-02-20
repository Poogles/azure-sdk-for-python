"""
Sample demonstrating transaction support in Azure Service Bus.

Transactions in Service Bus allow you to group multiple operations (send/receive/complete)
into an atomic unit where all operations either succeed together or all failand are rolled back.

This sample demonstrates:
1. Starting a transaction on a sender
2. Starting a transaction on a receiver
3. Settling messages within a transaction
4. Handling transaction rollback on errors
"""

import sys
from azure.servicebus import (
    ServiceBusClient,
    ServiceBusMessage,
    ServiceBusTransactionContext,
)
from azure.identity import DefaultAzureCredential


def sample_send_with_transaction(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how to send messages within a transaction.
    
    All messages are either sent as a batch or all fail together.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the sender
    with client.get_queue_sender(queue_name) as sender:
        # Start a transaction
        with sender.start_transaction() as transaction:  # type: ServiceBusTransactionContext
            # Send multiple messages within the transaction
            # If any operation fails, all messages are not sent
            for i in range(3):
                message = ServiceBusMessage(f"Message {i} in transaction")
                sender.send_messages(message, transaction_context=transaction)
            
            # If we reach here without exception, the transaction will automatically
            # be committed when exiting the with block
    
    print("Messages sent successfully within transaction")


def sample_receive_and_settle_with_transaction(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how to receive and settle messages within a transaction.
    
    All settling operations (complete, abandon, dead-letter) are atomic.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the receiver
    with client.get_queue_receiver(queue_name) as receiver:
        # Receive messages
        messages = receiver.receive_messages(max_message_count=5, max_wait_time=5)
        
        if not messages:
            print("No messages received")
            return
        
        # Start a transaction for settling multiple messages
        with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
            for message in messages:
                try:
                    # Process the message
                    print(f"Processing: {message.body}")
                    
                    # Settlement within transaction
                    # All messages are either settled together or all fail
                    receiver.complete_message(message, transaction_context=transaction)
                except Exception as e:
                    # If an error occurs, the transaction will automatically rollback
                    # Messages will not be marked as completed
                    print(f"Error processing message: {e}")
                    receiver.dead_letter_message(
                        message,
                        reason="Processing failed",
                        error_description=str(e),
                        transaction_context=transaction,
                    )
    
    print("Messages settled successfully within transaction")


def sample_mixed_transaction(
    fully_qualified_namespace: str,
    receive_queue: str,
    send_queue: str,
):
    """
    Sample showing a more complex scenario with receiving from one queue
    and sending to another within a single transaction.
    
    This demonstrates: receive message > process > send result > complete original message
    all as an atomic transaction.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param receive_queue: The name of the queue to receive from
    :param send_queue: The name of the queue to send to
    """
    # Create the client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get receiver and sender
    with client.get_queue_receiver(receive_queue) as receiver:
        with client.get_queue_sender(send_queue) as sender:
            # Receive messages
            messages = receiver.receive_messages(max_message_count=5, max_wait_time=5)
            
            if not messages:
                print("No messages received")
                return
            
            # Start a transaction
            with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
                for message in messages:
                    try:
                        # Process the message
                        original_body = message.body
                        response_body = f"Response to: {original_body}"
                        
                        # Send response message within the same transaction
                        response_message = ServiceBusMessage(response_body)
                        sender.send_messages(response_message, transaction_context=transaction)
                        
                        # Complete the original message within the transaction
                        receiver.complete_message(message, transaction_context=transaction)
                        
                        print(f"Processed: {original_body}")
                    except Exception as e:
                        # If any error occurs, both send and receive operations are rolled back
                        print(f"Error in transaction: {e}")
                        raise


def sample_transaction_with_error_handling(
    fully_qualified_namespace: str, queue_name: str
):
    """
    Sample showing how transaction errors are handled.
    
    If an error occurs within the transaction block, the transaction
    is automatically aborted and no changes are committed.
    
    :param fully_qualified_namespace: The fully qualified Service Bus namespace
    :param queue_name: The name of the queue
    """
    # Create the client
    client = ServiceBusClient(
        fully_qualified_namespace=fully_qualified_namespace,
        credential=DefaultAzureCredential(),
    )
    
    # Get the receiver
    with client.get_queue_receiver(queue_name) as receiver:
        messages = receiver.receive_messages(max_message_count=5, max_wait_time=5)
        
        if not messages:
            print("No messages received")
            return
        
        try:
            # Start a transaction
            with receiver.start_transaction() as transaction:  # type: ServiceBusTransactionContext
                for i, message in enumerate(messages):
                    print(f"Processing message {i}: {message.body}")
                    
                    # Simulate an error condition
                    if i == 2:
                        raise ValueError("Simulated processing error!")
                    
                    # Complete message within transaction
                    receiver.complete_message(message, transaction_context=transaction)
                    
        except ValueError as e:
            # If an error occurs, the transaction is automatically rolled back
            # All messages will remain in the queue unmodified
            print(f"Transaction failed and was rolled back: {e}")
            print("All messages remain in queue and can be reprocessed")


if __name__ == "__main__":
    # Example usage - replace with your actual values
    fully_qualified_namespace = (
        "your-namespace.servicebus.windows.net"
    )
    queue_name = "myqueue"
    
    # Uncomment the example you want to run:
    
    # Send messages in a transaction
    # sample_send_with_transaction(fully_qualified_namespace, queue_name)
    
    # Receive and settle messages in a transaction
    # sample_receive_and_settle_with_transaction(fully_qualified_namespace, queue_name)
    
    # Mixed transaction
    # sample_mixed_transaction(fully_qualified_namespace, "input-queue", "output-queue")
    
    # Transaction with error handling
    # sample_transaction_with_error_handling(fully_qualified_namespace, queue_name)
    
    print("Samples ready - uncomment the example you want to run")

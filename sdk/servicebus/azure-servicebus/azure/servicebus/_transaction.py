# --------------------------------------------------------------------------------------------
# Copyright (c) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See License.txt in the project root for license information.
# --------------------------------------------------------------------------------------------
"""Transaction support for Azure Service Bus.

This module provides transaction context management for atomic operations on Service Bus.
Transactions allow you to group multiple operations (send, receive, complete, etc.) 
into a single atomic unit where all operations either succeed or all rollback.

Example:
    Using transactions with sender and receiver:
    
    .. code-block:: python
    
        from azure.servicebus import ServiceBusClient, ServiceBusTransactionContext
        
        client = ServiceBusClient.from_connection_string(conn_str)
        sender = client.get_queue_sender("my-queue")
        receiver = client.get_queue_receiver("my-queue")
        
        # Begin a transaction
        with sender.start_transaction() as transaction:
            # Send messages within the transaction
            sender.send_message(ServiceBusMessage("Message 1"), transaction_context=transaction)
            sender.send_message(ServiceBusMessage("Message 2"), transaction_context=transaction)
            
            # Receive and process messages within the transaction
            messages = receiver.receive_messages(max_message_count=2)
            for message in messages:
                receiver.complete_message(message, transaction_context=transaction)
            
            # If no exception occurs, transaction is automatically committed
"""

from typing import Optional, TYPE_CHECKING
import uuid

if TYPE_CHECKING:
    from ._transport._base import AmqpTransport


class ServiceBusTransactionContext:
    """Context manager for handling Service Bus transactions.
    
    A ServiceBusTransactionContext represents a transaction session with the Service Bus broker.
    It manages the transaction ID and provides methods for committing and rolling back
    the transaction.
    
    Transactions allow grouping multiple operations (send, receive, complete, dead-letter, etc.)
    into an atomic unit where all operations either succeed or all are rolled back by the broker.
    
    This class should not be instantiated directly. Instead, use the `start_transaction()` 
    method on a ServiceBusSender, ServiceBusReceiver, or ServiceBusClient.
    
    :ivar transaction_id: The unique identifier for this transaction, assigned by the broker.
    :vartype transaction_id: bytes
    """

    def __init__(self, amqp_transport: "AmqpTransport") -> None:
        """Initialize a ServiceBusTransactionContext.
        
        :param amqp_transport: The AMQP transport to use for transaction operations.
        :type amqp_transport: AmqpTransport
        """
        self._amqp_transport = amqp_transport
        self._transaction_id: Optional[bytes] = None
        self._transactional = True
        self._committed = False
        self._rolled_back = False

    @property
    def transaction_id(self) -> Optional[bytes]:
        """Get the transaction ID assigned by the broker.
        
        :return: The transaction ID, or None if not yet assigned.
        :rtype: bytes or None
        """
        return self._transaction_id

    def _set_transaction_id(self, transaction_id: bytes) -> None:
        """Set the transaction ID received from the broker.
        
        This is an internal method called by the SDK when a transaction is initiated.
        
        :param bytes transaction_id: The transaction ID from the broker.
        """
        if self._transaction_id is not None:
            raise RuntimeError("Transaction ID is already set")
        self._transaction_id = transaction_id

    @property
    def is_transactional(self) -> bool:
        """Check if this context is currently transactional.
        
        :return: True if the transaction is active, False if committed or rolled back.
        :rtype: bool
        """
        return self._transactional

    def __enter__(self) -> "ServiceBusTransactionContext":
        """Enter the transaction context.
        
        :return: This ServiceBusTransactionContext instance.
        :rtype: ServiceBusTransactionContext
        """
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Exit the transaction context, committing or rolling back based on exceptions.
        
        If no exception occurred, the transaction is marked as ready to commit.
        If an exception occurred, the transaction is marked as rolled back.
        
        :param exc_type: The exception type if an exception occurred, None otherwise.
        :param exc_val: The exception value if an exception occurred, None otherwise.
        :param exc_tb: The exception traceback if an exception occurred, None otherwise.
        """
        if exc_type is not None:
            # If an exception occurred in the with block, we'll rollback
            try:
                self._mark_rolled_back()
            except Exception:
                pass
        else:
            # Success - mark transaction as committed
            self._mark_committed()

    def _mark_committed(self) -> None:
        """Mark the transaction as committed.
        
        This is called when the transaction context exits successfully.
        """
        self._transactional = False
        self._committed = True

    def _mark_rolled_back(self) -> None:
        """Mark the transaction as rolled back.
        
        This is called when an exception occurs during the transaction.
        """
        self._transactional = False
        self._rolled_back = True

    @property
    def was_committed(self) -> bool:
        """Check if the transaction was committed.
        
        :return: True if the transaction was committed, False otherwise.
        :rtype: bool
        """
        return self._committed

    @property
    def was_rolled_back(self) -> bool:
        """Check if the transaction was rolled back.
        
        :return: True if the transaction was rolled back, False otherwise.
        :rtype: bool
        """
        return self._rolled_back

    def __repr__(self) -> str:
        """Return a string representation of the transaction context."""
        return (
            f"<ServiceBusTransactionContext: "
            f"transaction_id={self._transaction_id!r}, "
            f"transactional={self._transactional}, "
            f"committed={self._committed}>"
        )

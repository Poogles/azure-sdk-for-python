"""
Unit tests for Azure Service Bus transaction support.

Tests cover:
- Creating and managing transaction contexts
- Transaction state tracking
- Integration with sender and receiver operations
"""

import pytest
from unittest import mock
from azure.servicebus import (
    ServiceBusSender,
    ServiceBusReceiver,
    ServiceBusTransactionContext,
)
from azure.servicebus.exceptions import ServiceBusTransactionError


class TestServiceBusTransactionContext:
    """Tests for ServiceBusTransactionContext class."""

    def test_transaction_context_creation(self):
        """Test creating a transaction context."""
        # Mock AMQP transport
        mock_transport = mock.MagicMock()
        
        # Create transaction context
        transaction = ServiceBusTransactionContext(mock_transport)
        
        # Verify initial state
        assert transaction.transaction_id is None
        assert transaction.is_transactional is True
        assert transaction.was_committed is False
        assert transaction.was_rolled_back is False

    def test_transaction_id_setter(self):
        """Test setting transaction ID."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        
        # Set transaction ID
        transaction_id = b"test-transaction-id-12345"
        transaction._set_transaction_id(transaction_id)
        
        # Verify transaction ID is set
        assert transaction.transaction_id == transaction_id

    def test_transaction_id_cannot_be_set_twice(self):
        """Test that transaction ID cannot be set twice."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        
        # Set transaction ID first time
        transaction._set_transaction_id(b"id1")
        
        # Attempting to set again should raise
        with pytest.raises(RuntimeError, match="Transaction ID is already set"):
            transaction._set_transaction_id(b"id2")

    def test_transaction_context_manager_success(self):
        """Test transaction context manager with successful completion."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        transaction._set_transaction_id(b"test-id")
        
        # Use context manager
        with transaction:
            assert transaction.is_transactional is True
        
        # After exiting successfully, should be marked as committed
        assert transaction.is_transactional is False
        assert transaction.was_committed is True
        assert transaction.was_rolled_back is False

    def test_transaction_context_manager_exception(self):
        """Test transaction context manager with exception."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        transaction._set_transaction_id(b"test-id")
        
        # Use context manager with exception
        try:
            with transaction:
                assert transaction.is_transactional is True
                raise ValueError("Test error")
        except ValueError:
            pass
        
        # After exception, should be marked as rolled back
        assert transaction.is_transactional is False
        assert transaction.was_committed is False
        assert transaction.was_rolled_back is True

    def test_transaction_repr(self):
        """Test transaction string representation."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        transaction._set_transaction_id(b"test-id")
        
        repr_str = repr(transaction)
        assert "ServiceBusTransactionContext" in repr_str
        assert "test-id" in repr_str
        assert "transactional=True" in repr_str


class TestSenderTransactionIntegration:
    """Tests for transaction integration with ServiceBusSender."""

    @mock.patch("azure.servicebus._servicebus_sender.ServiceBusSender._check_live")
    @mock.patch("azure.servicebus._servicebus_sender.ServiceBusSender._mgmt_request_response_with_retry")
    def test_sender_start_transaction(self, mock_mgmt_request, mock_check_live):
        """Test starting a transaction on sender."""
        # Setup mocks
        mock_transport = mock.MagicMock()
        mock_mgmt_request.return_value = b"transaction-id-123"
        
        # Create sender with mocked dependencies
        sender = ServiceBusSender.__new__(ServiceBusSender)
        sender._amqp_transport = mock_transport
        sender._check_live = mock_check_live
        sender._mgmt_request_response_with_retry = mock_mgmt_request
        
        # Start transaction
        transaction = sender.start_transaction()
        
        # Verify transaction was created and ID was set
        assert isinstance(transaction, ServiceBusTransactionContext)
        assert transaction.transaction_id == b"transaction-id-123"
        assert transaction.is_transactional is True
        
        # Verify mgmt operation was called correctly
        mock_mgmt_request.assert_called_once()


class TestReceiverTransactionIntegration:
    """Tests for transaction integration with ServiceBusReceiver."""

    @mock.patch("azure.servicebus._servicebus_receiver.ServiceBusReceiver._check_live")
    @mock.patch("azure.servicebus._servicebus_receiver.ServiceBusReceiver._mgmt_request_response_with_retry")
    def test_receiver_start_transaction(self, mock_mgmt_request, mock_check_live):
        """Test starting a transaction on receiver."""
        # Setup mocks
        mock_transport = mock.MagicMock()
        mock_mgmt_request.return_value = b"transaction-id-456"
        
        # Create receiver with mocked dependencies
        receiver = ServiceBusReceiver.__new__(ServiceBusReceiver)
        receiver._amqp_transport = mock_transport
        receiver._check_live = mock_check_live
        receiver._mgmt_request_response_with_retry = mock_mgmt_request
        
        # Start transaction
        transaction = receiver.start_transaction()
        
        # Verify transaction was created and ID was set
        assert isinstance(transaction, ServiceBusTransactionContext)
        assert transaction.transaction_id == b"transaction-id-456"
        assert transaction.is_transactional is True


class TestTransactionStateManagement:
    """Tests for transaction state management."""

    def test_mark_committed(self):
        """Test marking transaction as committed."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        
        # Initially transactional
        assert transaction.is_transactional is True
        assert transaction.was_committed is False
        
        # Mark as committed
        transaction._mark_committed()
        
        # Verify state changed
        assert transaction.is_transactional is False
        assert transaction.was_committed is True

    def test_mark_rolled_back(self):
        """Test marking transaction as rolled back."""
        mock_transport = mock.MagicMock()
        transaction = ServiceBusTransactionContext(mock_transport)
        
        # Initially transactional
        assert transaction.is_transactional is True
        assert transaction.was_rolled_back is False
        
        # Mark as rolled back
        transaction._mark_rolled_back()
        
        # Verify state changed
        assert transaction.is_transactional is False
        assert transaction.was_rolled_back is True


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

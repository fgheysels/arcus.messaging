using System;
using System.Threading;
using System.Threading.Tasks;
using Arcus.Messaging.Abstractions.ServiceBus;
using Arcus.Messaging.ServiceBus;
using Arcus.Messaging.Tests.Unit.MessagePump.Fixture;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace Arcus.Messaging.Tests.Unit.MessageHandling.ServiceBus
{
    public class ServiceBusMessageContextTests
    {
        [Fact]
        public async Task RenewMessageLockAsync_WithReceiver_RenewsReceivedMessageLock()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: $"message-id-{Guid.NewGuid()}",
                lockedUntil: initialExpiry);
            int renewalCount = 0;
            ServiceBusReceivedMessage renewedMessage = null;
            CancellationToken renewalToken = default;
            var receiver = new StubServiceBusReceiver(() => message)
            {
                OnRenewingMessageLockAsync = (receivedMessage, token) =>
                {
                    renewalCount++;
                    renewedMessage = receivedMessage;
                    renewalToken = token;
                    // The SDK stores the lock expiry in this AMQP message annotation.
                    receivedMessage.GetRawAmqpMessage().MessageAnnotations["x-opt-locked-until"] = renewedExpiry.UtcDateTime;
                    return Task.CompletedTask;
                }
            };
            using var cancellation = new CancellationTokenSource();

            ServiceBusMessageContext context = ServiceBusMessageContext.Create(
                $"job-id-{Guid.NewGuid()}",
                ServiceBusEntityType.Queue,
                receiver,
                message);
            var legacyContext = new AzureServiceBusMessageContext(context);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(cancellation.Token);

            // Assert
            Assert.True(renewalCount == 1, $"The message lock should be renewed once, but was renewed {renewalCount} times.");
            Assert.Same(message, renewedMessage);
            Assert.Equal(cancellation.Token, renewalToken);
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
            Assert.Equal(renewedExpiry, legacyContext.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WithSessionReceiver_TracksSessionExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            DateTimeOffset laterExpiry = renewedExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: "message-id",
                lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = CreateSessionReceiver(initialExpiry, renewedExpiry);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver, message);
            var legacyContext = new AzureServiceBusMessageContext(context);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(CancellationToken.None);
            var renewedLockedUntil = context.SystemProperties.LockedUntil;
            var legacyRenewedLockedUntil = legacyContext.SystemProperties.LockedUntil;
            receiver.CurrentSessionLockedUntil = laterExpiry;
            var laterLockedUntil = context.SystemProperties.LockedUntil;

            // Assert
            Assert.True(receiver.SessionRenewalCount == 1, $"The session lock should be renewed once, but was renewed {receiver.SessionRenewalCount} times.");
            Assert.Equal(CancellationToken.None, receiver.SessionRenewalToken);
            Assert.True(receiver.MessageRenewalCount == 0, $"The message lock should not be renewed for a session receiver, but was renewed {receiver.MessageRenewalCount} times.");
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, renewedLockedUntil);
            Assert.Equal(renewedExpiry, legacyRenewedLockedUntil);
            Assert.Equal(laterExpiry, laterLockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenSessionReceiverRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "message-id");
            var expected = new InvalidOperationException("Session renewal failed");
            var receiver = new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromException<DateTimeOffset>(expected)
            };
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver, message);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WithSession_TracksSessionExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            DateTimeOffset laterExpiry = renewedExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: $"message-id-{Guid.NewGuid()}",
                lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = CreateSessionReceiver(initialExpiry, renewedExpiry);
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver, CancellationToken.None);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, eventArgs);
            var legacyContext = new AzureServiceBusMessageContext(context);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(CancellationToken.None);
            var renewedLockedUntil = context.SystemProperties.LockedUntil;
            var legacyRenewedLockedUntil = legacyContext.SystemProperties.LockedUntil;
            receiver.CurrentSessionLockedUntil = laterExpiry;
            var laterLockedUntil = context.SystemProperties.LockedUntil;
            var legacyLaterLockedUntil = legacyContext.SystemProperties.LockedUntil;

            // Assert
            Assert.True(receiver.SessionRenewalCount == 1, $"The session lock should be renewed once, but was renewed {receiver.SessionRenewalCount} times.");
            Assert.Equal(CancellationToken.None, receiver.SessionRenewalToken);
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, renewedLockedUntil);
            Assert.Equal(renewedExpiry, legacyRenewedLockedUntil);
            Assert.Equal(laterExpiry, laterLockedUntil);
            Assert.Equal(laterExpiry, legacyLaterLockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: "message-id",
                lockedUntil: initialExpiry);
            var expected = new InvalidOperationException("Renewal failed");
            ServiceBusReceivedMessage renewedMessage = null;
            CancellationToken renewalToken = default;
            var receiver = new StubServiceBusReceiver(() => message)
            {
                OnRenewingMessageLockAsync = (receivedMessage, token) =>
                {
                    renewedMessage = receivedMessage;
                    renewalToken = token;
                    return Task.FromException(expected);
                }
            };
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver, message);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Same(message, renewedMessage);
            Assert.Equal(CancellationToken.None, renewalToken);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenSessionRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "message-id");
            var expected = new InvalidOperationException("Session renewal failed");
            var receiver = new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromException<DateTimeOffset>(expected)
            };
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver, CancellationToken.None);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, eventArgs);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        private static StubServiceBusSessionReceiver CreateSessionReceiver(DateTimeOffset initialExpiry, DateTimeOffset renewedExpiry)
        {
            return new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromResult(renewedExpiry)
            };
        }
    }
}

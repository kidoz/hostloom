namespace HostLoom.AspNetCore.WebSockets;

internal sealed partial class WebSocketSession
{
    private async ValueTask SubscribeAsync(HubFrame frame)
    {
        if (
            frame.StreamId == Guid.Empty
            || string.IsNullOrWhiteSpace(frame.Topic)
            || !_configuration.TryGetTopic(frame.Topic, out var topic)
        )
        {
            DenySubscription(
                frame.StreamId,
                topic: null,
                "topic_not_found",
                HubFaultCodes.TopicNotFound,
                "The requested topic is not registered."
            );
            return;
        }

        if (frame.Key is { Length: > 256 })
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "key_too_long",
                HubFaultCodes.InvalidFrame,
                "The subscription key is too long."
            );
            return;
        }

        if (!topic.Keyed && !string.IsNullOrEmpty(frame.Key))
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "key_not_allowed",
                HubFaultCodes.InvalidFrame,
                "This topic does not accept subscription keys."
            );
            return;
        }

        if (topic.Keyed && !topic.AllowTopicWideSubscription && string.IsNullOrEmpty(frame.Key))
        {
            // A keyless subscriber to a keyed topic would receive every key's events, so unless
            // the registration opted in, a missing key is denied before the policy runs: a policy
            // that only checks scope would otherwise approve a cross-key wildcard.
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "key_required",
                HubFaultCodes.Forbidden,
                "A subscription key is required for this topic."
            );
            return;
        }

        var credit = frame.Credit ?? 0;
        if (credit <= 0 || credit > _configuration.Options.MaximumCreditPerSubscription)
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "invalid_credit",
                HubFaultCodes.InvalidFrame,
                "Initial credit is outside the allowed range."
            );
            return;
        }

        // A provider ignoring cancellation keeps its slot until its enumerator is disposed.
        var limit = _configuration.Options.MaximumSubscriptionsPerConnection;
        if (
            _subscriptions.Count >= limit
            || (
                topic.SnapshotInvokerType is not null
                && Volatile.Read(ref _runningSnapshots) >= limit
            )
        )
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "capacity",
                HubFaultCodes.CapacityExceeded,
                "Too many subscriptions are active."
            );
            return;
        }

        var authorized = await _router
            .AuthorizeTopicAsync(topic, frame.Key, _user, _stop.Token)
            .ConfigureAwait(false);
        if (_stop.IsCancellationRequested)
            return;
        if (!authorized)
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "forbidden",
                HubFaultCodes.Forbidden,
                "The caller is not authorized for this topic."
            );
            return;
        }

        var state = new SubscriptionState(
            frame.StreamId,
            topic.Name,
            frame.Key,
            credit,
            _stop.Token
        );
        if (_requests.ContainsKey(frame.StreamId) || !_subscriptions.TryAdd(frame.StreamId, state))
        {
            DenySubscription(
                frame.StreamId,
                topic.Name,
                "duplicate_stream",
                HubFaultCodes.DuplicateStream,
                "The subscription stream is already active."
            );
            state.Stop(_outbound.Release);
            state.InitializationFinished();
            return;
        }

        _registry.Subscribe(this, topic.Name, frame.Key);
        WebSocketDiagnostics.SubscriptionAdded(topic.Name);
        if (
            !TryQueue(
                new HubFrame
                {
                    Kind = HubFrameKind.Subscribed,
                    StreamId = frame.StreamId,
                    Topic = topic.Name,
                    Key = frame.Key,
                    Credit = credit,
                }
            )
        )
        {
            state.Stop(_outbound.Release);
            state.InitializationFinished();
            AbortUnlessClosing();
            return;
        }

        StartSubscriptionInitialization(topic, state);
    }

    private void StartSubscriptionInitialization(TopicRoute topic, SubscriptionState state)
    {
#pragma warning disable CA2025 // RunAsync joins every tracked initialization task before releasing session state.
        var task = InitializeSubscriptionAsync(topic, state);
#pragma warning restore CA2025
        _subscriptionTasks[state] = task;
        if (task.IsCompleted)
        {
            _subscriptionTasks.TryRemove(state, out _);
        }
    }

    private async Task InitializeSubscriptionAsync(TopicRoute topic, SubscriptionState state)
    {
        // The timeout bounds the whole initialization, including every wait for credit. Without
        // it a client that never adds credit would hold the provider's enumerator and its DI scope
        // open for the life of the session.
        var timeout = _configuration.Options.SnapshotInitializationTimeout;
        var stalled = new CancellationTokenSource(timeout, _timeProvider);
        var initialization = CancellationTokenSource.CreateLinkedTokenSource(
            state.SnapshotCancellationToken,
            stalled.Token
        );
        var cancellationToken = initialization.Token;
        var hasProvider = topic.SnapshotInvokerType is not null;
        if (hasProvider)
            Interlocked.Increment(ref _runningSnapshots);
        var snapshot = hasProvider
            ? WriteSnapshotAsync(topic, state, cancellationToken)
            : Task.CompletedTask;
        try
        {
            await snapshot.WaitAsync(cancellationToken).ConfigureAwait(false);
            // A provider can treat cancellation as a normal end of enumeration.
            cancellationToken.ThrowIfCancellationRequested();
            if (!state.CompleteInitialization(_outbound.TryWriteReserved, _outbound.Release))
            {
                AbortUnlessClosing();
            }
        }
        catch (OperationCanceledException)
            when (state.SnapshotCancellationToken.IsCancellationRequested) { }
        catch (Exception) when (state.SnapshotCancellationToken.IsCancellationRequested) { }
        catch (Exception) when (stalled.IsCancellationRequested)
        {
            WebSocketLog.SnapshotStalled(_logger, topic.Name, Id, timeout.TotalMilliseconds);
            RemoveFailedSubscription(
                state,
                HubFaultCodes.SnapshotStalled,
                "The topic snapshot did not finish within the initialization timeout."
            );
        }
        catch (Exception exception)
        {
            WebSocketLog.SnapshotFailed(_logger, topic.Name, Id, exception);
            RemoveFailedSubscription(
                state,
                HubFaultCodes.SnapshotFailed,
                "The topic snapshot could not be loaded."
            );
        }
        finally
        {
            _subscriptionTasks.TryRemove(state, out _);
            // The session waits only for the deadline. The provider owns its scope, tokens
            // and credit semaphore until it actually returns, including after disconnect.
            _ = ReleaseSnapshotAsync();
        }

        async Task ReleaseSnapshotAsync()
        {
            await snapshot.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            initialization.Dispose();
            stalled.Dispose();
            state.InitializationFinished();
            if (hasProvider)
                Interlocked.Decrement(ref _runningSnapshots);
        }
    }

    private async Task WriteSnapshotAsync(
        TopicRoute topic,
        SubscriptionState state,
        CancellationToken cancellationToken
    )
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        cancellationToken.ThrowIfCancellationRequested();
        var context = new WebSocketTopicSnapshotContext(topic.Name, state.Key, _user);
        await foreach (
            var item in _router
                .GetTopicSnapshotAsync(topic, context, cancellationToken)
                .WithCancellation(cancellationToken)
                .ConfigureAwait(false)
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (
                state.Key is not null
                && !string.Equals(state.Key, item.Key, StringComparison.Ordinal)
            )
            {
                continue;
            }

            var frame = new HubFrame
            {
                Kind = HubFrameKind.Event,
                StreamId = state.StreamId,
                Topic = topic.Name,
                Key = item.Key,
                EventId = Guid.NewGuid(),
                Sequence = 0,
                Payload = item.Payload,
            };
            var encoded = _protocol.Encode(frame);
            var maximumMessageSize = _configuration.Options.MaximumMessageSize;
            if (encoded.Length > maximumMessageSize)
            {
                // The provider produced a value this session can never deliver. That is a
                // failure of this one stream, handled below like any other provider fault,
                // rather than a reason to abort the connection.
                WebSocketDiagnostics.EventDropped(topic.Name, "message_too_large");
                throw new InvalidDataException(
                    $"A WebSocket topic snapshot value encoded to {encoded.Length} bytes, above the {maximumMessageSize} byte limit."
                );
            }

            await state.WaitForCreditAsync(cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            var write = state.WriteSnapshot(() => TryQueue(frame, encoded));
            if (write is SnapshotWriteDisposition.Failed)
            {
                // Size was checked above, so a failed write means the outbound budget was
                // exhausted (the slow-client path already aborted) or the session is closing.
                AbortUnlessClosing();
                return;
            }

            if (write is SnapshotWriteDisposition.Stopped)
            {
                return;
            }
        }
    }

    /// <summary>
    /// Ends a subscription whose initialization failed: membership and state go first so no live
    /// event can follow the terminal fault on the stream.
    /// </summary>
    private void RemoveFailedSubscription(SubscriptionState state, string code, string message)
    {
        if (
            !_subscriptions.TryRemove(
                new KeyValuePair<Guid, SubscriptionState>(state.StreamId, state)
            )
        )
        {
            return;
        }

        _registry.Unsubscribe(this, state.Topic, state.Key);
        state.Stop(_outbound.Release);
        WebSocketDiagnostics.SubscriptionRemoved(state.Topic);
        if (!TryQueue(WebSocketRequestRouter.Fault(state.StreamId, code, message)))
        {
            AbortUnlessClosing();
        }
    }

    private void AddCredit(HubFrame frame)
    {
        if (
            _subscriptions.TryGetValue(frame.StreamId, out var subscription)
            && frame.Credit is { } credit
            && subscription.TryAddCredit(
                credit,
                _configuration.Options.MaximumCreditPerSubscription
            )
        )
        {
            return;
        }

        FaultSubscription(frame.StreamId, "Credit is invalid for this subscription.");
    }

    private void Acknowledge(HubFrame frame)
    {
        if (
            _subscriptions.TryGetValue(frame.StreamId, out var subscription)
            && frame.Sequence is { } sequence
            && sequence > 0
        )
        {
            subscription.Acknowledge(sequence);
            return;
        }

        FaultSubscription(frame.StreamId, "The acknowledgement is invalid.");
    }

    /// <summary>
    /// A fault after <c>subscribed</c> is terminal for the peer, so the subscription is removed
    /// before the fault is queued and no <c>complete</c> follows. Leaving it live would keep
    /// delivering events on a stream the client has already discarded.
    /// </summary>
    private void FaultSubscription(Guid streamId, string message)
    {
        _ = TryRemoveSubscription(streamId);
        _ = TryQueue(WebSocketRequestRouter.Fault(streamId, HubFaultCodes.InvalidFrame, message));
    }

    private bool TryRemoveSubscription(Guid streamId)
    {
        if (!_subscriptions.TryRemove(streamId, out var subscription))
        {
            return false;
        }

        _registry.Unsubscribe(this, subscription.Topic, subscription.Key);
        subscription.Stop(_outbound.Release);
        WebSocketDiagnostics.SubscriptionRemoved(subscription.Topic);
        return true;
    }

    private void Unsubscribe(Guid streamId, bool sendComplete)
    {
        if (!TryRemoveSubscription(streamId))
        {
            _ = TryQueue(
                WebSocketRequestRouter.Fault(
                    streamId,
                    HubFaultCodes.InvalidFrame,
                    "The subscription does not exist."
                )
            );
            return;
        }

        if (sendComplete)
        {
            _ = TryQueue(new HubFrame { Kind = HubFrameKind.Complete, StreamId = streamId });
        }
    }

    private void DenySubscription(
        Guid streamId,
        string? topic,
        string reason,
        string faultCode,
        string faultMessage
    )
    {
        WebSocketLog.SubscriptionDenied(_logger, Id, topic, reason);
        _ = TryQueue(WebSocketRequestRouter.Fault(streamId, faultCode, faultMessage));
    }
}

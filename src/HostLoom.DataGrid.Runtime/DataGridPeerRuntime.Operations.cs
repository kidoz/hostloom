using System.Diagnostics;
using HostLoom.DataGrid.Consensus;

namespace HostLoom.DataGrid.Runtime;

internal sealed partial class DataGridPeerRuntime
{
    internal Task<RaftCompletion> ProposeAsync(
        DataGridCommittedCommand command,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(command);
        return Submit(command, null, null, cancellationToken);
    }

    internal Task<RaftCompletion> ReadAsync(
        Guid map,
        DataGridKey key,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(key);
        return Submit(null, map, key, cancellationToken);
    }

    internal Task<RaftCompletion> ReadManyAsync(
        Guid map,
        IReadOnlyList<DataGridKey> keys,
        CancellationToken token
    )
    {
        var request = DataGridClientRequest.Read(map, keys);
        return Submit(null, map, null, token, request.Keys);
    }

    private async Task<RaftCompletion> Submit(
        DataGridCommittedCommand? command,
        Guid? map,
        DataGridKey? key,
        CancellationToken token,
        IReadOnlyList<DataGridKey>? keys = null,
        Guid principal = default,
        DataGridClientRequest? poll = null
    )
    {
        token.ThrowIfCancellationRequested();
        var operation = poll is null
            ? DataGridRuntimeDiagnostics.Operation(command)
            : "poll_changes";
        var started = Stopwatch.GetTimestamp();
        var outcome = "faulted";
        DataGridRuntimeDiagnostics.Begin(operation);
        try
        {
            var result = await SubmitCore(command, map, key, keys, principal, poll, token)
                .ConfigureAwait(false);
            outcome = DataGridRuntimeDiagnostics.Outcome(result.Kind);
            if (result.TimedOut)
                DataGridRuntimeDiagnostics.TimedOut(operation);
            if (result.Kind == RaftCompletionKind.Applied)
                DataGridRuntimeDiagnostics.AppliedResult(
                    _configuration,
                    _memberOrdinal,
                    command!,
                    result.Result!
                );
            return result;
        }
        catch (OperationCanceledException)
        {
            outcome = "canceled";
            throw;
        }
        catch (DataGridRuntimeAdmissionException exception)
        {
            outcome =
                exception.Failure == DataGridRuntimeAdmissionFailure.Capacity
                    ? "busy"
                    : "unavailable";
            throw;
        }
        finally
        {
            DataGridRuntimeDiagnostics.End(
                operation,
                outcome,
                Stopwatch.GetElapsedTime(started).TotalSeconds
            );
        }
    }

    private async Task<RaftCompletion> SubmitCore(
        DataGridCommittedCommand? command,
        Guid? map,
        DataGridKey? key,
        IReadOnlyList<DataGridKey>? keys,
        Guid principal,
        DataGridClientRequest? poll,
        CancellationToken token
    )
    {
        token.ThrowIfCancellationRequested();
        var callerToken = token;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5), _time);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(
            callerToken,
            deadline.Token
        );
        token = lifetime.Token;
        var result = new TaskCompletionSource<RaftCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var id = Guid.NewGuid();
        var bytes = command is null
            ? 128 + (keys?.Sum(item => item.ByteCount + 2) ?? (key is null ? 0 : key.ByteCount + 2))
            : DataGridCommittedCommandCodec.Encode(command).Length + 128;
        DataGridRuntimeOperationBudget.Lease? acquired =
            _operations.TryAcquire(principal, bytes, out var failure, _stop.IsCancellationRequested)
            ?? throw new DataGridRuntimeAdmissionException(failure);
        try
        {
            var reservation = acquired;
            var work = new DataGridRuntimeWork(
                () =>
                {
                    if (token.IsCancellationRequested)
                    {
                        reservation.Dispose();
                        result.TrySetCanceled(token);
                        return;
                    }
                    if (_pending.Count >= 128)
                    {
                        reservation.Dispose();
                        result.TrySetResult(new(id, RaftCompletionKind.Busy));
                        return;
                    }
                    _pending.Add(id, (result, command is null, reservation));
                    var effects = (command, poll, keys) switch
                    {
                        ({ } proposal, _, _) => _node.Propose(id, proposal),
                        (_, { } request, _) => _node.PollChanges(
                            id,
                            request.MapId,
                            request.ChangeCursor,
                            Now()
                        ),
                        (_, _, { } batch) => _node.ReadMany(id, map!.Value, batch, Now()),
                        _ => _node.Read(id, map!.Value, key!, Now()),
                    };
                    Apply(effects);
                },
                exception =>
                {
                    reservation.Dispose();
                    result.TrySetException(exception);
                },
                bytes,
                Control: false,
                Principal: principal
            );
            if (!_queue.TryWrite(work, out failure, _stop.IsCancellationRequested))
            {
                throw new DataGridRuntimeAdmissionException(failure);
            }
            acquired = null; // Queue/pending completion now owns the charge.
        }
        finally
        {
            acquired?.Dispose();
        }
        // Cancellation after posting may leave an admitted mutation; logical identity stays caller-owned.
        try
        {
            return await result.Task.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
            when (deadline.IsCancellationRequested && !callerToken.IsCancellationRequested)
        {
            return new(
                id,
                command is null
                    ? RaftCompletionKind.Unavailable
                    : RaftCompletionKind.OutcomeUnknown,
                TimedOut: true
            );
        }
    }

    public async Task<DataGridClientReply> ExecuteAsync(
        Guid principal,
        DataGridClientRequest request,
        CancellationToken cancellationToken
    )
    {
        if (principal == Guid.Empty)
            throw new ArgumentException("Authenticated principal required.", nameof(principal));
        ArgumentNullException.ThrowIfNull(request);
        RaftCompletion completion;
        try
        {
            var command = request.Kind switch
            {
                DataGridMessageKind.Read or DataGridMessageKind.PollChanges => null,
                DataGridMessageKind.Mutation => DataGridCommittedCommand.Mutate(
                    principal,
                    request.Mutation!,
                    Now()
                ),
                DataGridMessageKind.OpenSession => DataGridCommittedCommand.OpenSession(
                    principal,
                    request.OpenNonce,
                    request.OpenNotAfter,
                    Now()
                ),
                DataGridMessageKind.CloseSession => DataGridCommittedCommand.CloseSession(
                    principal,
                    request.SessionNumber,
                    request.RequestNumber,
                    Now()
                ),
                _ => throw new InvalidDataException("Invalid client operation."),
            };
            completion = await Submit(
                    command,
                    request.MapId,
                    null,
                    cancellationToken,
                    request.Kind == DataGridMessageKind.Read ? request.Keys : null,
                    principal,
                    request.Kind == DataGridMessageKind.PollChanges ? request : null
                )
                .ConfigureAwait(false);
        }
        catch (DataGridRuntimeAdmissionException exception)
        {
            return DataGridClientReply.Failed(
                new(
                    exception.Failure == DataGridRuntimeAdmissionFailure.Capacity
                        ? DataGridClientFailureCode.CapacityExceeded
                        : DataGridClientFailureCode.QuorumUnavailable,
                    false
                )
            );
        }
        catch (Exception exception) when (exception is IOException or OperationCanceledException)
        {
            return DataGridClientReply.Failed(
                new(
                    request.Kind is DataGridMessageKind.Read or DataGridMessageKind.PollChanges
                        ? DataGridClientFailureCode.QuorumUnavailable
                        : DataGridClientFailureCode.OutcomeUnknown,
                    true
                )
            );
        }
        if (completion.Kind == RaftCompletionKind.Read)
            return DataGridClientReply.Completed(
                DataGridMessageKind.ReadResult,
                read: completion.ReadResult!
            );
        if (completion.Kind == RaftCompletionKind.Changes)
            return DataGridClientReply.Completed(
                DataGridMessageKind.PollChangesResult,
                changePage: completion.ChangePage!
            );
        if (completion.Kind == RaftCompletionKind.Applied)
        {
            var result = completion.Result!;
            if (result.Status == DataGridApplyStatus.Completed)
                return DataGridClientReply.Completed(
                    request.Kind switch
                    {
                        DataGridMessageKind.Mutation => DataGridMessageKind.MutationResult,
                        DataGridMessageKind.OpenSession => DataGridMessageKind.OpenSessionResult,
                        _ => DataGridMessageKind.CloseSessionResult,
                    },
                    result
                );
            return DataGridClientReply.Failed(
                new(
                    result.Status switch
                    {
                        DataGridApplyStatus.SessionExpired =>
                            DataGridClientFailureCode.SessionExpired,
                        DataGridApplyStatus.RequestRetired =>
                            DataGridClientFailureCode.RequestRetired,
                        DataGridApplyStatus.RequestIdentityMismatch =>
                            DataGridClientFailureCode.RequestIdentityMismatch,
                        DataGridApplyStatus.CapacityExceeded =>
                            DataGridClientFailureCode.CapacityExceeded,
                        DataGridApplyStatus.MissingMap => DataGridClientFailureCode.MissingMap,
                        _ => DataGridClientFailureCode.InvalidRequest,
                    },
                    true
                )
            );
        }
        if (completion.Kind == RaftCompletionKind.NotLeader && Status.LeaderId is { } leader)
            return DataGridClientReply.Failed(
                new(
                    DataGridClientFailureCode.Redirect,
                    false,
                    _configuration.GetMember(leader).MemberId
                )
            );
        return DataGridClientReply.Failed(
            new(
                completion.Kind switch
                {
                    RaftCompletionKind.OutcomeUnknown => DataGridClientFailureCode.OutcomeUnknown,
                    RaftCompletionKind.Busy or RaftCompletionKind.CapacityExceeded =>
                        DataGridClientFailureCode.CapacityExceeded,
                    RaftCompletionKind.InvalidRequest => DataGridClientFailureCode.InvalidRequest,
                    _ => DataGridClientFailureCode.QuorumUnavailable,
                },
                completion.Kind
                    is RaftCompletionKind.OutcomeUnknown
                        or RaftCompletionKind.Unavailable
                        or RaftCompletionKind.CapacityExceeded
            )
        );
    }
}

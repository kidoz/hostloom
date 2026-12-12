namespace HostLoom.Actors;

internal enum ActorSupervisionScope
{
    OneForOne,
    AllForOne,
    RestForOne,
}

// The parent and its supervised children share an admission lock. Only membership,
// signals and turn boundaries use that lock. Each runner owns its own handler.
internal sealed class ActorSupervision(ActorSupervisionScope scope, ActorRestartOptions options)
{
    private readonly LinkedList<Member> _members = new();
    private int _replacing;

    internal ActorRestartOptions Options { get; } = options;

    internal Member? Reserve(Action wake) =>
        scope == ActorSupervisionScope.OneForOne ? null : new Member(this, wake);

    private void Request(Member source, ActorFaultException reason)
    {
        // Reservation order survives out-of-order publication and name reuse.
        var first = scope == ActorSupervisionScope.AllForOne ? _members.First : source.Position;
        for (var node = first; node is not null; node = node.Next)
        {
            var member = node.Value;
            if (member.Published && member.RestartReason is null)
            {
                member.RestartReason = reason;
                _replacing++;
                member.Wake();
            }
        }
    }

    private void Arrive()
    {
        if (--_replacing != 0)
            return;

        // No replacement may start a user turn while another selected sibling
        // is still in its old turn, in cleanup, in backoff or initializing its replacement.
        foreach (var member in _members)
            member.Resume();
    }

    internal sealed class Member
    {
        private readonly ActorSupervision _supervisor;
        private TaskCompletionSource? _ready;

        internal Member(ActorSupervision supervisor, Action wake)
        {
            _supervisor = supervisor;
            Wake = wake;
            Position = supervisor._members.AddLast(this);
        }

        internal Action Wake { get; }
        internal LinkedListNode<Member> Position { get; }
        internal bool Published { get; set; }
        internal ActorFaultException? RestartReason { get; set; }

        internal void Fault(ActorFaultException reason)
        {
            if (RestartReason is null)
                _supervisor.Request(this, reason);
        }

        internal Task ReplacementReady()
        {
            if (RestartReason is null)
                return Task.CompletedTask;
            var ready = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _ready = ready;
            _supervisor.Arrive();
            return ready.Task;
        }

        internal void Resume()
        {
            RestartReason = null;
            _ready?.SetResult();
            _ready = null;
        }

        internal void Leave()
        {
            _supervisor._members.Remove(Position);
            if (RestartReason is not null && _ready is null)
                _supervisor.Arrive();
            Resume();
        }
    }
}

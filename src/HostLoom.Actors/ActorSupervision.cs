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

    internal Member? Reserve() =>
        scope == ActorSupervisionScope.OneForOne ? null : new Member(this);

    private void Request(Member source)
    {
        // Reservation order survives out-of-order publication and name reuse.
        var first = scope == ActorSupervisionScope.AllForOne ? _members.First : source.Position;
        for (var node = first; node is not null; node = node.Next)
        {
            var member = node.Value;
            if (member.Published && !member.Pending)
            {
                member.Pending = true;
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
        // is still in its old turn, in cleanup, in backoff or in its factory.
        foreach (var member in _members)
            member.Resume();
    }

    internal sealed class Member
    {
        private readonly ActorSupervision _supervisor;
        private TaskCompletionSource<bool>? _idle;
        private TaskCompletionSource? _ready;

        internal Member(ActorSupervision supervisor)
        {
            _supervisor = supervisor;
            Position = supervisor._members.AddLast(this);
        }

        internal LinkedListNode<Member> Position { get; }
        internal bool Published { get; set; }
        internal bool Pending { get; set; }

        internal void Fault()
        {
            if (!Pending)
                _supervisor.Request(this);
        }

        // A restart is control state. Waking an idle reader consumes no mailbox
        // capacity and does not enqueue a synthetic user message.
        internal ValueTask<bool> WaitForWork()
        {
            _idle = new(TaskCreationOptions.RunContinuationsAsynchronously);
            return new(_idle.Task);
        }

        internal void Wake()
        {
            _idle?.SetResult(true);
            _idle = null;
        }

        internal Task ReplacementReady()
        {
            if (!Pending)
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
            Pending = false;
            _ready?.SetResult();
            _ready = null;
        }

        internal void Leave()
        {
            _supervisor._members.Remove(Position);
            if (Pending && _ready is null)
                _supervisor.Arrive();
            Resume();
            Wake();
        }
    }
}

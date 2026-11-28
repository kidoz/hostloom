using Xunit;

namespace HostLoom.Tests;

public static class TestWait
{
    public static async Task WaitUntilAsync(Func<bool> condition)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("The condition was not met within 10 seconds.");
            }

            await Task.Delay(5, TestContext.Current.CancellationToken);
        }
    }
}

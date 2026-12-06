using System;
using System.Threading.Tasks;

namespace TqkLibrary.Concurrency.TaskQueues
{
    internal static class WorkQueueExtensions
    {
        //fire-and-forget on threadpool: exceptions (ex: user IWork impl throws ObjectDisposedException) are reported
        //through onException (must never throw) to avoid UnobservedTaskException, since nobody awaits these tasks
        internal static Task TaskDispose(this IWork work, Action<Exception> onException)
        {
            if (work is not null) return Task.Run(() => { try { work.Dispose(); } catch (Exception ex) { onException(ex); } });
            return Task.CompletedTask;
        }
        internal static Task TaskCancel(this IWork work, Action<Exception> onException)
        {
            if (work is not null) return Task.Run(() => { try { work.Cancel(); } catch (Exception ex) { onException(ex); } });
            return Task.CompletedTask;
        }
    }
}
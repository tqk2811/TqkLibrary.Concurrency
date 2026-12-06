# Backlog TqkLibrary.Concurrency

Việc còn treo / nên làm. Mục `[Cao]` xếp đầu. Xử lý xong thì xoá mục trong cùng commit với bản sửa.

### [Thấp] `ShutDown`/`Cancel` dispose work trên thread pool, chưa xong khi hàm trả về

- **Vấn đề**: work trong hàng chờ được `Task.Run(Dispose)` rồi bỏ task; `ShutDown()` trả về khi việc dispose có thể chưa chạy, và `WaitForShutDownAsync` không chờ phần này.
- **Vị trí**: `TqkLibrary.Concurrency/TaskQueues/WorkQueue.cs:435-448`.
- **Vì sao**: người gọi tưởng tài nguyên đã giải phóng (vd thoát app ngay sau `ShutDown`).
- **Ngày ghi**: 2026-11-30

### [Thấp] `Add`/`AddRange` nhận lại work đang chạy, work có thể chạy hai lần song song

- **Vấn đề**: kiểm trùng chỉ dựa trên `_QueueSet` (hàng chờ), không xét `_Runnings`; work đang chạy được `Add` lại sẽ vào hàng chờ và chạy thêm lần nữa trong khi lần đầu chưa xong (cùng instance, có thể đã bị `Dispose` ở lần đầu).
- **Vị trí**: `TqkLibrary.Concurrency/TaskQueues/WorkQueue.cs:323`, `:346`.
- **Vì sao**: cần quyết định hành vi (từ chối trả `false`, hay cho phép chạy lại sau khi lần đầu xong); đổi hành vi công khai nên chưa tự sửa.
- **Ngày ghi**: 2026-12-06

### [Thấp] Thiếu project unit test

- **Vấn đề**: repo chỉ có `ConsoleTest` chạy tay; các nhánh tinh vi của `WorkQueue` (RunLockObject, Prioritize, OnRunComplete một lần, Cancel khi đang chạy, WaitForShutDownAsync timeout) và `WaitQueue` (MaxAccess, huỷ khi chờ, dispose hai lần) không có test tự động.
- **Vị trí**: `ConsoleTest/WorkQueueTest.cs`.
- **Vì sao**: code đồng bộ hoá dễ hồi quy khi sửa.
- **Ngày ghi**: 2026-11-30

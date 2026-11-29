# Backlog TqkLibrary.Concurrency

Việc còn treo / nên làm. Mục `[Cao]` xếp đầu. Xử lý xong thì xoá mục trong cùng commit với bản sửa.

### [Thấp] Lỗi `Dispose`/`Cancel` của work bị nuốt im lặng, không qua `OnException`

- **Vấn đề**: `TaskDispose`/`TaskCancel` bọc `catch { }` rỗng, trong khi `WorkCompleted` báo lỗi `Dispose` qua `OnException`.
- **Vị trí**: `TqkLibrary.Concurrency/TaskQueues/WorkQueueExtensions.cs:9-18` (gọi từ `WorkQueue.cs:369`, `:375`, `:402`, `:408`, `:440`, `:443`).
- **Vì sao**: lỗi dọn dẹp của work bị huỷ/shutdown không ai thấy; hành vi không nhất quán.
- **Ngày ghi**: 2026-11-30

### [Thấp] `ShutDown`/`Cancel` dispose work trên thread pool, chưa xong khi hàm trả về

- **Vấn đề**: work trong hàng chờ được `Task.Run(Dispose)` rồi bỏ task; `ShutDown()` trả về khi việc dispose có thể chưa chạy, và `WaitForShutDownAsync` không chờ phần này.
- **Vị trí**: `TqkLibrary.Concurrency/TaskQueues/WorkQueue.cs:435-448`.
- **Vì sao**: người gọi tưởng tài nguyên đã giải phóng (vd thoát app ngay sau `ShutDown`).
- **Ngày ghi**: 2026-11-30

### [Thấp] Thiếu project unit test

- **Vấn đề**: repo chỉ có `ConsoleTest` chạy tay; các nhánh tinh vi của `WorkQueue` (RunLockObject, Prioritize, OnRunComplete một lần, Cancel khi đang chạy, WaitForShutDownAsync timeout) và `WaitQueue` (MaxAccess, huỷ khi chờ, dispose hai lần) không có test tự động.
- **Vị trí**: `ConsoleTest/WorkQueueTest.cs`.
- **Vì sao**: code đồng bộ hoá dễ hồi quy khi sửa.
- **Ngày ghi**: 2026-11-30

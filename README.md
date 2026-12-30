# Lecture 07 – Client-Centric Session Proxy Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 7 (Lecture 07 – Consistency Models)
- **Nhóm bài tập:** Group 1 – Attendance Labs
- **Tên bài tập:** Client-Centric Session Proxy Simulator
- **Ngôn ngữ / Stack:** Python 3 (thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** Client proxy between client apps and 3 replicated stores (`S1`, `S2`, `S3`) tracking session vectors (`V_read`, `V_write`).
- **Sản phẩm bàn giao (Deliverables):** Proxy & replica simulator code, stale-replica recovery trace, design report.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **Session Vector Tracking & Validation Logic (40%):** Correct tracking and comparison of client `V_read` and `V_write` vectors.
  - **Monotonic Reads & Read-Your-Writes Enforcement (30%):** Proxy enforces both session guarantees across replica switches.
  - **Stale Replica Write-Set Fetching & Recovery (20%):** Proxy stalls and fetches missing write sets when routed to stale replica.
  - **Code Documentation & Design Report (10%):** Clean code comments and clear explanation of session guarantee behavior.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Chạy giao diện tương tác mô phỏng Session Proxy:**
   ```bash
   cd lect7
   python session_proxy.py --delay 5
   ```
3. **Ví dụ chuỗi lệnh kiểm chứng Read-Your-Writes & Monotonic Reads trong dấu nhắc `proxy>`:**
   ```text
   write alice S1 name Alice
   raw S2 name
   read alice S2 name
   tick 5
   write bob S1 name Bob
   read alice S1 name
   raw S3 name
   read alice S3 name
   status
   quit
   ```

---

## Ảnh chụp màn hình kết quả chạy chương trình

![Kết quả chạy chương trình Lecture 07](screenshots/demo.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Mã nguồn:** [session_proxy.py](session_proxy.py)  
**Log thực nghiệm:** [session.log](session.log)  
**Môi trường:** Python 3, thư viện chuẩn, thao tác kiểm thử bằng Bash và giao diện lệnh tương tác.

## 1. Mục tiêu và phạm vi

Xây dựng proxy quản lý lịch sử phiên của từng client khi truy cập ba replica `S1`, `S2`, `S3`. Các replica có thể tạm thời chứa dữ liệu khác nhau do cập nhật được sao chép có độ trễ.

Proxy thực hiện hai bảo đảm:

- **Read-Your-Writes:** lần đọc của client phải được phục vụ trên lịch sử đã bao gồm các write trước đó được xác nhận của chính client.
- **Monotonic Reads:** các lần đọc tiếp theo của cùng client không được quay về lịch sử cũ hơn lịch sử đã quan sát.

Khi replica đích chưa đáp ứng lịch sử phiên, proxy tạm hoãn trả kết quả, lấy các write còn thiếu và áp dụng chúng trước khi đọc.

Hệ thống được mô phỏng trong một tiến trình Python. Ba replica là ba đối tượng giữ trạng thái riêng; không có socket server hoặc mạng vật lý. Độ trễ sao chép được điều khiển bằng thời gian mô phỏng `tick` để có thể quan sát và lặp lại từng tình huống bằng thao tác tay.

## 2. Kiến trúc và thành phần

```text
              Client alice / bob / carol
                          |
                       read/write
                          v
                 +------------------+
                 |   SessionProxy   |
                 | V_read, V_write  |
                 | rieng tung client|
                 +---------+--------+
                           |
                    Validate / Fetch
                           v
                 +------------------+
                 |     Cluster      |
                 | time, pending    |
                 +---------+--------+
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
         +-------+     +-------+     +-------+
         |  S1   |     |  S2   |     |  S3   |
         |vector |     |vector |     |vector |
         |history|     |history|     |history|
         | data  |     | data  |     | data  |
         +-------+     +-------+     +-------+

raw SERVER KEY: doc truc tiep replica, bo qua SessionProxy.
tick COUNT: chuyen cac message sao chep nen da den han.
```

| Thành phần | Vai trò |
| --- | --- |
| `Write` | Bản ghi bất biến chứa replica xuất phát, vector timestamp, key và value. |
| `Replica` | Quản lý vector, lịch sử đã áp dụng, buffer chờ phụ thuộc và dữ liệu hiện tại. |
| `Cluster` | Quản lý ba replica, lên lịch sao chép nền và lấy write set còn thiếu. |
| `SessionProxy` | Lưu lịch sử phiên từng client và kiểm tra điều kiện trước khi phục vụ. |
| `merge()` | Lấy giá trị lớn nhất theo từng thành phần của hai vector. |
| `covers()` | Kiểm tra replica đã bao gồm toàn bộ lịch sử yêu cầu hay chưa. |
| `main()` | Phân tích tham số và xử lý các lệnh tương tác. |

Lệnh `raw` dùng làm đối chứng để quan sát dữ liệu cũ tại replica. Kết quả của lệnh này không cập nhật lịch sử phiên và không được bảo vệ bởi proxy.

## 3. Vector phiên và điều kiện phục vụ

### 3.1. Ý nghĩa vector của replica

Mỗi replica khởi tạo vector `[0,0,0]`. Ba thành phần lần lượt đếm số write xuất phát từ `S1`, `S2`, `S3` đã được áp dụng tại replica đó.

Ví dụ:

```text
[2,1,0] = đã áp dụng 2 write từ S1, 1 write từ S2, 0 write từ S3.
```

Đây là bộ đếm write, không phải bộ đếm mọi sự kiện. Lệnh đọc không làm tăng vector của replica. Khi nhận bản sao của một write đã có trong lịch sử, replica cũng không tăng vector thêm lần nữa.

### 3.2. Ý nghĩa V_read và V_write

Proxy giữ hai vector riêng cho mỗi client:

| Vector | Ý nghĩa và thời điểm cập nhật |
| --- | --- |
| `V_read` | Lịch sử đã quan sát qua các lần đọc thành công; được gộp với vector của replica sau khi đọc. |
| `V_write` | Mốc lịch sử từ các write đã được xác nhận của client; được gộp với vector của write sau khi ghi thành công. |

Hai vector ban đầu đều là `[0,0,0]`. Việc cập nhật sử dụng `max` theo từng thành phần, không thay thế bằng một mốc có thể làm mất lịch sử trước đó.

Vector mô tả lịch sử theo replica xuất phát, không đếm số lần ghi của riêng một client. Vì vậy, Bob có thể chỉ ghi một lần nhưng nhận `V_write=[2,0,0]` nếu write đó là write thứ hai xuất phát từ S1.

### 3.3. Kiểm tra trước khi đọc

Proxy kết hợp yêu cầu của hai bảo đảm:

```python
required = merge(session['V_read'], session['V_write'])
```

Trong đó:

```python
def merge(a, b):
    return [max(x, y) for x, y in zip(a, b)]


def covers(local, required):
    return all(x >= y for x, y in zip(local, required))
```

Replica chỉ phục vụ ngay khi `local[k] >= required[k]` với mọi thành phần `k`. Nếu chưa đủ, proxy gọi `fetch()` để lấy lịch sử còn thiếu, sau đó kiểm tra lại trước khi đọc.

Không được so sánh bằng tổng các thành phần hoặc dùng phép so sánh list của Python. Chẳng hạn `[2,0,0]` không bao gồm `[1,1,0]`, mặc dù hai vector có cùng tổng là 2: vector thứ nhất vẫn thiếu một write từ S2.

### 3.4. Xử lý write

Khi client ghi tại một replica:

1. Proxy kiểm tra replica đã bao gồm `V_write` trước đó của client.
2. Nếu cần, lấy các write cũ còn thiếu trước khi chấp nhận write mới của client.
3. Replica tăng thành phần vector của chính mình và tạo bản ghi `Write`.
4. Áp dụng write cục bộ và lên lịch sao chép sang hai replica còn lại.
5. Proxy cập nhật `V_write` rồi in `WRITE ACK`.

Việc kiểm tra trước write giữ thứ tự các write liên tiếp của cùng client khi client đổi replica. Phần kiểm thử chính tập trung vào Read-Your-Writes và Monotonic Reads.

## 4. Sao chép, lấy write set và áp dụng dữ liệu

### 4.1. Sao chép nền theo tick

Với `--delay 5`, write tạo tại thời điểm mô phỏng `t` được lên lịch gửi tới hai replica còn lại tại `t + 5`. Thời gian chỉ tiến lên khi nhập lệnh `tick`.

`tick 5` không có nghĩa chương trình ngủ 5 giây. Nó tăng đồng hồ mô phỏng thêm 5 đơn vị rồi chuyển các message đã đến hạn.

Đây là cách tạo divergence có kiểm soát: sau một write cục bộ, replica khác vẫn có thể trả dữ liệu cũ trước khi các message nền được chuyển.

### 4.2. Lấy write set theo yêu cầu

`Cluster.fetch()` tìm những write thuộc lịch sử yêu cầu mà replica đích chưa áp dụng, loại bản trùng theo định danh write rồi chuyển chúng cho replica đích.

Ví dụ, đích có `[1,0,0]` nhưng cần `[2,0,0]`, nên phải nhận write thứ hai xuất phát từ S1, định danh `S1:2`.

Định danh trong code là cặp `(origin, sequence)`, trong đó `sequence` là thành phần tương ứng với origin trong vector của write. Write được lưu bằng dataclass bất biến và vector dạng tuple, giúp timestamp không bị thay đổi khi các replica tiếp tục hoạt động.

Proxy áp dụng các bản ghi thực tế qua `Replica.receive()`, không chỉ gán vector đích bằng vector yêu cầu. Nếu sau khi lấy lịch sử mà đích vẫn chưa đủ mới, yêu cầu đọc không được trả về như thể đã thành công.

`BLOCKED` trong log thể hiện việc tạm hoãn trả kết quả trong quá trình xử lý đồng bộ. Phiên bản này không mô phỏng thời gian truyền riêng cho thao tác FETCH; FETCH được xử lý ngay trong cùng một lệnh.

### 4.3. Phụ thuộc, bản trùng và ghi đồng thời

Replica chỉ áp dụng write khi:

- Write là write kế tiếp của origin đó, không bỏ qua số thứ tự trước.
- Các thành phần phụ thuộc từ origin khác đã được áp dụng đủ.

Write chưa đủ điều kiện nằm trong buffer. Sau mỗi lần áp dụng, replica kiểm tra lại buffer để tìm write tiếp theo có thể thực hiện.

Write đã có trong `history` được bỏ qua khi nhận lại. Vì vậy, nếu proxy đã FETCH một write, message sao chép nền của cùng write vẫn có thể nằm trong `pending`, nhưng khi đến nơi nó không được áp dụng lần thứ hai.

Với nhiều write đồng thời trên cùng key, chương trình chọn giá trị theo thứ tự xác định `(sum(vector), origin)`, tránh phụ thuộc vào thứ tự message đến. Tổng vector ở đây dùng để tạo thứ tự chọn giá trị và sắp xếp lịch sử; việc kiểm tra lịch sử phiên vẫn luôn dùng `covers()` theo từng thành phần. Đây là chính sách chọn một giá trị, không phải cơ chế giữ hoặc gộp mọi giá trị xung đột.

## 5. Quy trình kiểm thử tay

### 5.1. Khởi động và lưu log

Từ thư mục gốc repository, chạy bằng Bash:

```bash
cd lect7
python -u session_proxy.py --delay 5 | tee session.log
```

Sau khi xuất hiện `proxy>`, các lệnh bên dưới được nhập vào chương trình mô phỏng, không nhập trực tiếp vào Bash. Các tình huống được thực hiện liên tiếp trong cùng một phiên để giữ dữ liệu và lịch sử client.

### 5.2. Read-Your-Writes khi chuyển replica

```text
write alice S1 name Alice
raw S2 name
read alice S2 name
session alice
status
```

Quan sát cần đối chiếu: đọc trực tiếp S2 chưa thấy dữ liệu; đọc qua proxy phải FETCH write của Alice trước khi trả về `Alice`.

### 5.3. Hội tụ sau sao chép nền

```text
tick 5
status
```

Sau khi chuyển các message đến hạn, cả ba replica phải có `name='Alice'`, vector `[1,0,0]`.

### 5.4. Monotonic Reads với cập nhật của client khác

```text
write bob S1 name Bob
read alice S1 name
session alice
raw S3 name
read alice S3 name
```

Alice đã quan sát `Bob` tại S1, nên lần đọc sau tại S3 không được quay lại `Alice`. Đây là tình huống phân biệt hai vector: Alice không phải người ghi cập nhật thứ hai, nhưng `V_read` vẫn phải ghi nhớ cập nhật đó.

### 5.5. So sánh vector khác origin

```text
write carol S2 city Hue
raw S1 city
read carol S1 city
session carol
```

S1 đang có `[2,0,0]`, trong khi write của Carol yêu cầu `[1,1,0]`. Proxy phải nhận ra thành phần S2 còn thiếu và lấy write `S2:1` trước khi trả về `Hue`.

### 5.6. Kiểm tra trạng thái cuối

```text
tick 5
status
quit
```

Sau tình huống trên, ba replica phải cùng có vector `[2,1,0]`, dữ liệu `name='Bob'`, `city='Hue'`, không còn message nền hoặc write chờ phụ thuộc.

## 6. Kết quả thực nghiệm

Các đoạn dưới đây được trích từ [session.log](session.log). Tiền tố lời nhắc `proxy>` được lược bỏ để dễ đọc. Phần hiển thị danh sách lệnh không được tính là sự kiện dữ liệu.

### 6.1. Read-Your-Writes

```text
[S1] APPLY S1:1 name='Alice' | vector=[1, 0, 0]
[PROXY] WRITE ACK client=alice via S1 | V_write=[1, 0, 0]
[RAW] S2: name=None | vector=[0, 0, 0]; bypassed proxy
[PROXY] BLOCKED S2: local=[0, 0, 0], need=[1, 0, 0]
[PROXY] FETCH S1:1 from S1 -> S2
[S2] APPLY S1:1 name='Alice' | vector=[1, 0, 0]
[PROXY] READ client=alice via S2: name='Alice' | vector=[1, 0, 0] | V_read=[1, 0, 0]
```

S2 ban đầu không có write của Alice. Proxy phát hiện thiếu lịch sử, lấy đúng write `S1:1`, áp dụng và trả về `Alice`. Sau thao tác, phiên Alice có `V_read=[1,0,0]`, `V_write=[1,0,0]`.

### 6.2. Monotonic Reads

```text
[S1] APPLY S1:2 name='Bob' | vector=[2, 0, 0]
[PROXY] WRITE ACK client=bob via S1 | V_write=[2, 0, 0]
[PROXY] READ client=alice via S1: name='Bob' | vector=[2, 0, 0] | V_read=[2, 0, 0]
[RAW] S3: name='Alice' | vector=[1, 0, 0]; bypassed proxy
[PROXY] BLOCKED S3: local=[1, 0, 0], need=[2, 0, 0]
[PROXY] FETCH S1:2 from S1 -> S3
[S3] APPLY S1:2 name='Bob' | vector=[2, 0, 0]
[PROXY] READ client=alice via S3: name='Bob' | vector=[2, 0, 0] | V_read=[2, 0, 0]
```

Tại thời điểm này, log phiên Alice cho thấy `V_read=[2,0,0]` nhưng `V_write=[1,0,0]`. Nếu chỉ kiểm tra `V_write`, S3 sẽ được phép trả phiên bản cũ. Kết hợp hai vector buộc S3 nhận thêm `S1:2`, giữ lịch sử đọc của Alice không lùi lại.

### 6.3. Lịch sử thiếu ở một thành phần vector

```text
[S2] APPLY S2:1 city='Hue' | vector=[1, 1, 0]
[PROXY] WRITE ACK client=carol via S2 | V_write=[1, 1, 0]
[RAW] S1: city=None | vector=[2, 0, 0]; bypassed proxy
[PROXY] BLOCKED S1: local=[2, 0, 0], need=[1, 1, 0]
[PROXY] FETCH S2:1 from S2 -> S1
[S1] APPLY S2:1 city='Hue' | vector=[2, 1, 0]
[PROXY] READ client=carol via S1: city='Hue' | vector=[2, 1, 0] | V_read=[2, 1, 0]
```

Proxy không bị đánh lừa bởi tổng vector bằng nhau. Sau khi bổ sung write từ S2, S1 đạt `[2,1,0]` và có thể phục vụ yêu cầu của Carol.

### 6.4. Trạng thái hội tụ cuối cùng

```text
[NETWORK] time=10; delivering due updates
[S2] APPLY S1:2 name='Bob' | vector=[2, 1, 0]
[S3] APPLY S2:1 city='Hue' | vector=[2, 1, 0]
S1: vector=[2, 1, 0], data={'name': 'Bob', 'city': 'Hue'}, buffered=0
S2: vector=[2, 1, 0], data={'name': 'Bob', 'city': 'Hue'}, buffered=0
S3: vector=[2, 1, 0], data={'name': 'Bob', 'city': 'Hue'}, buffered=0
time=10, pending messages=0
```

Các replica có cùng dữ liệu và lịch sử sau khi những message còn lại được chuyển. Điều này minh họa hội tụ khi không phát sinh write mới và các message sao chép được xử lý đầy đủ.

### 6.5. Tổng hợp quan sát từ log

| Chỉ tiêu | Kết quả |
| --- | --- |
| Write được xác nhận | 3: Alice ghi `name=Alice`, Bob ghi `name=Bob`, Carol ghi `city=Hue`. |
| Đọc qua proxy thành công | 4. |
| Đọc trực tiếp để đối chứng | 3. |
| Yêu cầu bị tạm hoãn do thiếu lịch sử | 3. |
| Write được FETCH theo yêu cầu | 3: `S1:1`, `S1:2`, `S2:1`. |
| Thời gian mô phỏng cuối | 10 tick, sau hai lần tăng thêm 5 tick. |
| Vector cuối của S1, S2, S3 | Cùng là `[2,1,0]`. |
| Dữ liệu cuối | Cùng là `{'name': 'Bob', 'city': 'Hue'}`. |
| Buffer phụ thuộc cuối | 0 trên cả ba replica. |
| Message nền còn lại | 0. |

Các số liệu mô tả phiên kiểm thử đã lưu, không phải điều kiện mọi chuỗi thao tác khác đều phải có cùng số lần FETCH hoặc BLOCKED.

## 7. Phân tích và hạn chế

Hai bảo đảm có vai trò khác nhau. Read-Your-Writes yêu cầu replica biết các write trước đó của client; Monotonic Reads còn phải giữ cả lịch sử client đã đọc từ những cập nhật do người khác tạo ra. Vì vậy, `V_read` và `V_write` không thể thay thế lẫn nhau.

Một lần đọc hợp lệ không nhất thiết trả về dữ liệu mới nhất trên toàn cụm. Replica chỉ cần đáp ứng lịch sử phiên yêu cầu. Cơ chế này cũng không cố định một giá trị mãi mãi sau khi client ghi: cập nhật được chọn về sau có thể thay đổi giá trị, trong khi lịch sử vẫn bao gồm write trước đó.

Các giới hạn của phiên bản hiện tại:

- Ba replica và proxy chạy trong cùng một tiến trình; truyền cập nhật là lời gọi hàm và hàng đợi mô phỏng, chưa có TCP hoặc RPC thực tế.
- Mô hình dùng độ trễ theo tick, không mô phỏng mất gói, lỗi node hoặc mạng phân vùng.
- FETCH được xử lý đồng bộ ngay trong một lệnh; không có cơ chế chờ hoặc retry bất đồng bộ ngoài tiến trình.
- Trạng thái replica, session và lịch sử nằm trong bộ nhớ. Thoát rồi chạy lại sẽ khởi tạo từ trạng thái rỗng.
- Mỗi replica lưu toàn bộ lịch sử write; chi phí bộ nhớ và quét lịch sử tăng theo số write.
- Vector được theo dõi cho toàn bộ kho dữ liệu, nên có thể yêu cầu lấy cả lịch sử không trực tiếp liên quan tới key đang đọc.
- Quy tắc chọn một giá trị khi write đồng thời không giữ tất cả nhánh xung đột để người dùng hòa giải.

Phiên log hiện có xác nhận Read-Your-Writes, Monotonic Reads, so sánh vector khác origin và hội tụ nền trong các tình huống đã thực hiện. Các cơ chế buffer khi phụ thuộc đến sai thứ tự và chọn giá trị khi ghi đồng thời được mô tả theo mã nguồn; chúng không phải tình huống được ghi nhận riêng trong phiên log này.

## 8. Kết luận

Proxy duy trì được lịch sử phiên riêng cho từng client và bổ sung các write còn thiếu trước khi phục vụ tại replica cũ. Kết quả thực nghiệm cho thấy Alice đọc lại được cập nhật của mình khi chuyển sang S2, không quay về phiên bản cũ khi chuyển sang S3, và Carol đọc được cập nhật từ S2 tại S1 sau bước FETCH.

Sau khi thời gian mô phỏng đạt 10 tick, ba replica cùng có vector `[2,1,0]`, dữ liệu `name='Bob'`, `city='Hue'`, không còn message nền hoặc write chờ phụ thuộc. Kết quả thể hiện việc bảo vệ lịch sử của từng client có thể thực hiện theo yêu cầu, trong khi các replica vẫn được phép khác nhau tạm thời trước khi hội tụ.

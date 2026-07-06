def partition(array, pivot):
    left, center, right = [], [], []
    for item in array:
        if item < pivot:
            left.append(item)
        elif item > pivot:
            right.append(item)
        else:
            center.append(item)
    return left, center, right


def quicksort(array):
    if len(array) <= 1:
        return array
    middle_index = len(array) // 2
    pivot = array[middle_index]
    left, center, right = partition(array, pivot)
    return quicksort(left) + center + quicksort(right)


# def delivery(array, limit, right_index, left_idex=0, count=0, diff=0):
#     # Базовый случай рекурсии.
#     if left_idex > right_index:
#         print(count)
#         return
#     if diff < array[left_idex]:
#         diff = limit
#     if array[right_index] == diff:
#         count += 1
#         right_index -= 1
#     else:
#         diff = diff - array[right_index]
#         if diff == array[left_idex]:
#             left_idex += 1
#             right_index -= 1
#             count += 1
#             diff = 0
#         elif diff > array[left_idex]:
#             diff -= array[left_idex]
#             left_idex += 1
#             right_index -= 1
#             count += 1
#         elif diff < array[left_idex]:
#             right_index -= 1
#             count += 1
#             diff = 0
#     delivery(array, limit, right_index, left_idex, count, diff)
def delivery(array, limit):
    left_index = 0
    right_index = len(array) - 1
    count = 0
    while left_index <= right_index:
        total = array[left_index] + array[right_index]
        if total <= limit:
            left_index += 1
        right_index -= 1
        count += 1
    return count


num_arr = quicksort([int(num) for num in input().split()])
limit = int(input())
length_arr = len(num_arr) - 1
# delivery(num_arr, limit, length_arr)
print(delivery(num_arr, limit))

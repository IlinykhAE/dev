def main():
    num_list = [int(num) for num in input().split()]
    find_num = int(input())
    left = 0
    right = len(num_list)
    flag = True
    while left < right:
        mid = (left + right) // 2
        if num_list[mid] == find_num:
            while num_list[mid] == num_list[mid-1] and mid > 0:
                mid -= 1
            print(mid)
            flag = False
            break
        if num_list[mid] < find_num:
            left = mid + 1
        else:
            right = mid
    if flag:
        print(right)


if __name__ == '__main__':
    main()

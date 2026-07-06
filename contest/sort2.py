def main():
    n = int(input())
    n_arr = [int(num) for num in input().split()]
    count_arr = [0] * n
    count = 0
    if n_arr[n-1] == 0:
        return 1
    for i in range(n):
        count_arr[n_arr[i]] = 1
        if count_arr[0:i+1] == [1] * (i + 1):
            count += 1
    print(count)


if __name__ == '__main__':
    main()

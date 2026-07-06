def main():
    n = int(input())
    n_arr = [int(num) for num in input().split()]
    m = int(input())
    m_arr = [int(num) for num in input().split()]
    pos = 0
    for i in range(m):
        for j in range(n):
            if m_arr[i] == n_arr[j]:
                n_arr[pos], n_arr[j] = n_arr[j], n_arr[pos]
                pos += 1
    for index in range(pos, n):
        current = n_arr[index]
        prev = index - 1
        while prev >= pos and n_arr[prev] > current:
            n_arr[prev + 1] = n_arr[prev]
            prev -= 1
        n_arr[prev + 1] = current
    print(' '.join(map(str, n_arr)))


if __name__ == '__main__':
    main()

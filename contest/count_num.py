def main():
    nums = [int(num) for num in input().split()]
    result_list = [None] * len(nums)
    for i in range(len(nums)):
        count = 0
        for j in range(len(nums)):
            if nums[i] > nums[j]:
                count += 1
        result_list[i] = count
    return ' '.join(map(str, result_list))
    

if __name__ == '__main__':
    print(main())

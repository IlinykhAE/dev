# from array import array


def main():
    # example_array = array('l', [int(num) for num in input().split()])
    example_array = [int(num) for num in input().split()]
    work_array = []
    flag = False
    for i in range(0, len(example_array) - 1):
        work_array.append(example_array[i+1] - example_array[i])
    if 0 in work_array:
        return flag
    elif len(work_array) < 2:
        return flag
    elif work_array[0] < 0:
        return flag
    for index_up in range(1, len(work_array)):
        if work_array[index_up] < 0:
            for index_down in range(index_up, len(work_array)):
                if work_array[index_down] > 0:
                    flag = False
                    return flag
                else:
                    flag = True
    return flag


if __name__ == '__main__':
    print(main())

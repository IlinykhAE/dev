# import sys


# def main():
#     num_lines = int(input())
#     num_list = input().split()
#     for i in range(1, num_lines):
#         if num_list[i] in num_list[:i]:
#             del num_list[i]
#             num_list.append('_')
#     print(' '.join(num_list))


def main():
    num_lines = int(input())
    num_list = input().split()
    result_list = []
    for i in range(num_lines):
        if num_list[i] not in result_list:
            result_list.append(num_list[i])
    print(' '.join(result_list + ['_'] * (len(num_list) - len(result_list))))


if __name__ == '__main__':
    main()

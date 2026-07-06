# def main():
#     cur_str = [char for char in input()]
#     count = 1
#     max_length = 0
#     char_list = []
#     for j in range(len(cur_str) - max_length):
#         for i in range(j, len(cur_str) - 1):
#             char_list.append(cur_str[i])
#             if cur_str[i+1] not in char_list:
#                 count += 1
#             else:
#                 char_list = []
#                 break
#         max_length = max(count, max_length)
#         count = 1
#     return max_length
def main():
    cur_str = [char for char in input()]
    max_length = 0
    char_list = []
    for i in range(len(cur_str) - max_length):
        if cur_str[i] not in char_list:
            char_list.append(cur_str[i])
        else:
            char_list.append(cur_str[i])
            ind = char_list.index(cur_str[i]) + 1
            char_list = char_list[ind:]
        max_length = max(len(char_list), max_length)
    return max_length


if __name__ == '__main__':
    print(main())

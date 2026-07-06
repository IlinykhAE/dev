def is_correct_bracket_seq():
    example = list(input())
    staples_open = '[({'
    staples_close = '])}'
    if example == []:
        return True
    if len(example) % 2 != 0:
        return False
    if example[0] in staples_close or example[-1] in staples_open:
        return False
    # while len(example) > 1:
    #     last_stap = example.pop()
    #     index = len(example) - 1 - example[::-1].index(staples_open[staples_close.index(last_stap)])
    #     if index + 1 < len(example):
    #         index_staples = staples_close.index(last_stap)
    #         if example[index+1] in staples_close[:index_staples] or example[index+1] in staples_close[index_staples+1:]:
    #             return False
    #     example.pop(index)
    # if example == []:
    #     return True
    # else:
    #     return False
    i = 0
    while len(example) > 1:
        i -= 1
        if example[i] in staples_open:
            if example[i+1] == staples_close[staples_open.index(example[i])]:
                example.pop(i)
                example.pop(i+1)
                i = 0
            else:
                return False
    if example == []:
        return True


if __name__ == '__main__':
    try:
        print(is_correct_bracket_seq())
    except ValueError:
        print(False)

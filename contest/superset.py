def list_superset(list_set_1, list_set_2):
    flag = True

    if len(list_set_1) > len(list_set_2):
        max_list, min_list = list_set_1, list_set_2
    else:
        max_list, min_list = list_set_2, list_set_1
    for num in min_list:
        if num not in max_list:
            flag = False
    if flag and len(list_set_1) == len(list_set_2):
        return 'Наборы равны.'
    elif flag:
        return f'Набор {max_list} - супермножество.'
    elif flag is False:
        return 'Супермножество не обнаружено.'


# Примеры для проверки функции.
list_set_1 = [1, 3, 5, 7]
list_set_2 = [3, 5]
list_set_3 = [5, 3, 7, 1]
list_set_4 = [5, 6]

print(list_superset(list_set_1, list_set_2))
print(list_superset(list_set_2, list_set_3))
print(list_superset(list_set_1, list_set_3))
print(list_superset(list_set_2, list_set_4))

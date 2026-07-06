def min_platforms(robots: list[int], limit: int) -> int:
    """
    Функция для определения минимального количества транспортных платформ, необходимого для перевозки всех роботов.

    Параметры:
        - robots: массив целых чисел, представляющих вес отдельных роботов
        - limit: предельная грузоподъёмность одной платформы

    Возвращает:
        минимальное количество платформ, необходимое для перевозки всех роботов
    """

    left_pointer = 0
    right_pointer = len(robots) - 1
    platform_count = 0

    robots = sorted(robots)

    while left_pointer <= right_pointer:
        total_weight = robots[left_pointer] + robots[right_pointer]
        if total_weight <= limit:
            left_pointer += 1
        platform_count += 1
        right_pointer -= 1

    return platform_count


if __name__ == '__main__':
    robots = [int(i) for i in input().split()]
    limit = int(input())

    print(min_platforms(robots, limit))
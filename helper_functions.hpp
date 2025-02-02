#pragma once

#include <fstream>
#include <sstream>
#include <string>
#include <iostream>
#include <random>


// Function to get the short URL from the file
std::string get_short_url(const std::string& long_url, const std::string& file_name)
{
    std::ifstream url_file(file_name);
    std::string line;
    std::string short_url;
    bool found = false;

    if (url_file.is_open())
    {
        while (std::getline(url_file, line))
        {
            std::istringstream iss(line);
            std::string file_long_url, file_short_url;
            if (iss >> file_long_url >> file_short_url)
            {
                if (file_long_url == long_url)
                {
                    short_url = file_short_url;
                    found = true;
                    break;
                }
            }
        }
        url_file.close();
    }

    if (found)
    {
        return short_url;
    }
    else
    {
        return "";
    }
}

std::string generate_short_url() {
    const std::string chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    std::random_device rd;
    std::mt19937 generator(rd());

    std::uniform_int_distribution<size_t> lengthDist(3, 8);  // Random length between 3 and 8
    std::uniform_int_distribution<size_t> charDist(0, chars.size() - 1);

    size_t length = lengthDist(generator);  // Generate a random length

    std::string shortURL;
    for (size_t i = 0; i < length; ++i) {
        shortURL += chars[charDist(generator)];
    }

    return shortURL;
}
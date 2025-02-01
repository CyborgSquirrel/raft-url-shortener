#pragma once

#include <fstream>
#include <sstream>
#include <string>
#include <iostream>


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


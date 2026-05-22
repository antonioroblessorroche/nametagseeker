package com.example.cs2weapons.mapper;

import com.example.cs2weapons.model.SkinItem;
import com.example.cs2weapons.model.source.SkinSource;
import com.example.cs2weapons.model.source.WeaponSource;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.util.List;

@Mapper(componentModel = "spring")
public interface WeaponMapper {
    
    default String mapWeapon(WeaponSource source) {
        if (source == null) {
            return null;
        }
        return source.getName();
    }

    List<String> mapWeapons(List<WeaponSource> sources);

    @Mapping(target = "name", source = "name")
    @Mapping(target = "rarity", source = "rarity")
    SkinItem mapSkin(SkinSource source);

    List<SkinItem> mapSkins(List<SkinSource> sources);
}
